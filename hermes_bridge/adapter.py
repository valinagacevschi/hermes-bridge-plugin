"""Phone bridge to a Hermes gateway.

Laptop-app sessions are clients of their canonical owner, never switch_session
bindings. The owner admits the phone turn into its existing FIFO and persists
both transcript rows; the bridge delivers the final reply on the phone chat.
"""

import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import logging
import mimetypes
import os
import random
import re
import secrets
import subprocess
import sys
import threading
import time
import types
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import quote, urlencode

import websockets
from websockets.exceptions import ConnectionClosed

from gateway.platforms.base import (
    AudioFormat,
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    Platform,
    ProcessingOutcome,
    SendResult,
    StreamingTTSHandle,
)

from . import (
    bot_activity,
    bot_chats,
    bot_notify,
    bot_rooms,
    bot_subagents,
    local_owner,
    session_queued,
)
from .bots_policy import (
    blocked_bot_capabilities,
    bots_flag_enabled,
    fetch_profiles_snapshot,
    list_bots,
    require_bots_enabled,
)
from .capability import CapabilityDescriptor
from .crypto import load_psk, open_blob, open_frame, seal, seal_blob
from .local_api import API_SERVER_PORT, SESSION_HEADER, LocalApi
from .local_progress import LocalTurnProgress
from .operation_dispatch import OperationDispatcher, _LocalRpcError, _RpcError, _http_error_detail
from .pair import read_env
from .pair_command import register_pair_command
from .session_continue import (
    bare_key_phone_session_from_payload,
    bridge_thread_id,
    continuation_switch_target,
    continuation_thread_id,
    hermes_session_to_continue,
    is_continuation_thread,
    is_continued_row,
    is_local_owned_session,
    is_local_platform_id,
    local_owned_continue_result,
    new_bridge_chat_id,
    phone_session_from_continuation_thread,
    resolve_message_session_id,
    rewrite_listed_sessions,
    stamp_bare_key_session_id,
    stamp_phone_session_id,
)
from .streaming_voice import (
    STT_MAX_DURATION_S,
    LiveSttSession,
    StreamingTtsState,
    new_stream_id,
    stt_expired,
    wav_b64_for_pcm,
)

_LIVE_EDIT_INTERVAL_S = 0.8
#: Explicit timeout for one local JSON-RPC call, covering both send and recv.
_LOCAL_RPC_TIMEOUT_S = 30.0

logger = logging.getLogger(__name__)
_PRIVATE_IMPORT_WARNED: set[str] = set()


class _LineageSessionDB:
    """``resolve_resume_session_id`` / ``get_compression_lineage`` over a storage handle's lineage reader.

    The caller probes a SessionDB by those two names; Hermes v0.23.3 renamed the reads to
    ``resolve_resume_target`` / ``resume_lineage_ids`` on ``handle.lineage``. Both answers carry the
    same meaning: the session a resume loads, and the segments a display resume reads.
    """

    def __init__(self, lineage: Any) -> None:
        self._lineage = lineage

    def resolve_resume_session_id(self, session_id: str) -> str:
        return str(self._lineage.resolve_resume_target(session_id))

    def get_compression_lineage(self, session_id: str) -> List[str]:
        # The caller keeps lineage only when it is a list; the storage seam answers a tuple.
        return [str(sid) for sid in self._lineage.resume_lineage_ids(session_id)]


def _lineage_session_db(store: Any) -> Any:
    """The SessionDB-shaped reader for a store whose ``_db`` is pin-only, else None."""
    try:
        handle = store._scoped_persistence()
    except Exception as exc:
        _warn_private_import_once("gateway.session.SessionStore._scoped_persistence", exc)
        return None
    lineage = getattr(handle, "lineage", None) if handle is not None else None
    if lineage is None:
        return None
    if not callable(getattr(lineage, "resolve_resume_target", None)):
        return None
    if not callable(getattr(lineage, "resume_lineage_ids", None)):
        return None
    return _LineageSessionDB(lineage)


def _warn_private_import_once(module: str, exc: Exception) -> None:
    if not isinstance(exc, (ImportError, AttributeError)):
        return
    if module not in _PRIVATE_IMPORT_WARNED:
        _PRIVATE_IMPORT_WARNED.add(module)
        logger.warning(
            "[hermes_bridge] private Hermes helper %s unavailable: %s",
            module,
            type(exc).__name__,
        )

_SKILL_INVOCATION_PREFIX = "[IMPORTANT: The user has invoked the "
_SINGLE_SKILL_MARKER = "The full skill content is loaded below.]"
_SINGLE_SKILL_INSTRUCTION = "The user has provided the following instruction alongside the skill invocation: "
_RUNTIME_NOTE = "\n\n[Runtime note:"
_BUNDLE_MARKER = " skill bundle,"
_BUNDLE_USER_INSTRUCTION = "\nUser instruction: "
_BUNDLE_FIRST_SKILL_BLOCK = "\n\n[Loaded as part of the "
_THREAD_CORE_PROFILE_LIMIT = 2000
_THREAD_PHONE_SESSION_LIMIT = 1024
_MESSAGE_SESSION_LIMIT = 1024
_MESSAGE_REPLY_TO_LIMIT = 512
_BRANCH_MAX_PAGES = 200
_STREAM_PREFIX_SCAN_LIMIT = 4096


def _stream_utf16_len(text: str) -> int:
    """UTF-16 code-unit length of ``text`` (phone string indices)."""
    return len(text.encode("utf-16-le")) // 2


def _stream_edit_prefix(
    previous: str, content: str, previous_units: int
) -> Tuple[int, int]:
    """Return (prefix code points, UTF-16 units kept) for a streamed edit."""
    if content.startswith(previous):
        return len(previous), previous_units
    prefix = _stream_common_prefix_len(previous, content, _STREAM_PREFIX_SCAN_LIMIT)
    return prefix, _stream_utf16_len(previous[:prefix])


def _stream_common_prefix_len(previous: str, content: str, limit: int) -> int:
    """Common prefix length in code points, bounded by ``limit``."""
    bound = min(len(previous), len(content), max(0, int(limit)))
    prefix = 0
    while prefix < bound and previous[prefix] == content[prefix]:
        prefix += 1
    return prefix


def _remember_bounded(mapping: Dict[str, Any], key: str, value: Any, limit: int) -> None:
    """Insert ``key`` as newest and evict the oldest entries beyond ``limit``."""
    mapping.pop(key, None)
    mapping[key] = value
    while len(mapping) > limit:
        mapping.pop(next(iter(mapping)), None)


class _PendingPrompt(NamedTuple):
    kind: str
    fields: Dict[str, Any]
    deadline: float


def _thread_core_profile_path(profile_id: str) -> str:
    return os.path.join(bot_notify._STATE_DIR, f"thread_core_profile_{profile_id}.json")


def _load_thread_core_profiles(profile_id: str) -> Dict[str, str]:
    path = _thread_core_profile_path(profile_id)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            raise ValueError("expected an object")
        valid = [
            (thread_id, core_profile)
            for thread_id, core_profile in raw.items()
            if isinstance(thread_id, str)
            and thread_id
            and isinstance(core_profile, str)
            and core_profile
        ]
        return dict(valid[-_THREAD_CORE_PROFILE_LIMIT:])
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        logger.debug("[hermes_bridge] thread profile map unavailable: %s", exc)
        return {}


def _save_thread_core_profiles(profile_id: str, mapping: Dict[str, str]) -> None:
    target = _thread_core_profile_path(profile_id)
    temporary = f"{target}.tmp"
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        bounded = dict(list(mapping.items())[-_THREAD_CORE_PROFILE_LIMIT:])
        with open(temporary, "w", encoding="utf-8") as handle:
            json.dump(bounded, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    except OSError as exc:
        logger.debug("[hermes_bridge] failed to persist thread profile map: %s", exc)
        try:
            os.unlink(temporary)
        except OSError:
            pass


def _bare_key_phone_session_path(profile_id: str) -> str:
    return os.path.join(bot_notify._STATE_DIR, f"bare_key_phone_session_{profile_id}.json")


def _load_bare_key_phone_session(profile_id: str) -> Optional[str]:
    path = _bare_key_phone_session_path(profile_id)
    try:
        with open(path, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if raw is None:
            return None
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
        raise ValueError("expected a string or null")
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        logger.debug("[hermes_bridge] bare-key phone session unavailable: %s", exc)
        return None


def _save_bare_key_phone_session(profile_id: str, session_id: Optional[str]) -> None:
    target = _bare_key_phone_session_path(profile_id)
    temporary = f"{target}.tmp"
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        value = session_id.strip() if isinstance(session_id, str) and session_id.strip() else None
        with open(temporary, "w", encoding="utf-8") as handle:
            json.dump(value, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    except OSError as exc:
        logger.debug("[hermes_bridge] failed to persist bare-key phone session: %s", exc)
        try:
            os.unlink(temporary)
        except OSError:
            pass


def _describe_skill_invocation(content: str) -> Optional[str]:
    try:
        from agent.skill_commands import describe_skill_invocation
        return describe_skill_invocation(content)
    except ImportError as exc:
        _warn_private_import_once("agent.skill_commands.describe_skill_invocation", exc)
        if not content.startswith(_SKILL_INVOCATION_PREFIX):
            return None
        match = re.match(re.escape(_SKILL_INVOCATION_PREFIX) + r'"([^"]*)"', content)
        if not match:
            return None
        name = match.group(1).strip()
        label = name if name.startswith("/") else f"/{name}"
        if _BUNDLE_MARKER in content:
            marker, end = _BUNDLE_USER_INSTRUCTION, _BUNDLE_FIRST_SKILL_BLOCK
            start = content.find(marker)
            stop = content.find(end, start + len(marker)) if start >= 0 else -1
        elif _SINGLE_SKILL_MARKER in content:
            marker, end = _SINGLE_SKILL_INSTRUCTION, _RUNTIME_NOTE
            start = content.rfind(marker)
            stop = content.find(end, start + len(marker)) if start >= 0 else -1
        else:
            start, stop = -1, -1
        instruction = content[start + len(marker):stop if stop >= 0 else None].strip() if start >= 0 else ""
        return f"{label} — {instruction}" if instruction else label


def _project_session_messages(data: Any) -> Any:
    if not isinstance(data, dict) or not isinstance(data.get("messages"), list):
        return data
    projected, deferred_reasoning = [], []
    for original in data["messages"]:
        if not isinstance(original, dict):
            continue
        row = dict(original)
        role = row.get("role")
        content = row.get("content") if isinstance(row.get("content"), str) else ""
        if role == "user":
            content = re.sub(
                r"^\[HANDOFF CONTEXT —[^\n]*\]\n[\s\S]*?\n\[/HANDOFF CONTEXT\]\n*",
                "",
                content,
                count=1,
            )
            row["content"] = content
            display_kind = row.get("display_kind")
            out_of_band = re.match(
                r"^\[OUT-OF-BAND USER MESSAGE —[^\n]*\]\n([\s\S]*?)\n\[/OUT-OF-BAND USER MESSAGE\]$",
                content,
            )
            if out_of_band:
                row["content"] = out_of_band.group(1).strip()
            elif display_kind == "steer":
                row["content"] = row.get("display_content") or ""
            elif display_kind is not None:
                continue
            else:
                description = _describe_skill_invocation(content)
                if description is not None:
                    row["content"] = description
                elif content.startswith(("[IMPORTANT:", "[System:")):
                    continue
            if not row.get("content"):
                continue
        elif role == "assistant":
            # Compaction summaries are stored as hidden assistant rows that
            # carry the whole prior context; they are agent-internal.
            if row.get("_compressed_summary") or row.get("display_kind") not in (None, "steer"):
                continue
            if row.get("finish_reason") == "tool_calls" and not content.strip():
                if row.get("reasoning"):
                    deferred_reasoning.append(str(row["reasoning"]))
                continue
            if not content.strip():
                continue
            if deferred_reasoning:
                row["reasoning"] = "\n\n".join([*deferred_reasoning, str(row.get("reasoning") or "")]).strip()
                deferred_reasoning.clear()
        else:
            continue
        projected.append(row)
    return {**data, "messages": projected}

PLATFORM_NAME = "hermes_bridge"

# Resolved per-instance, never at module scope. `Platform` (gateway/config.py)
# is a closed enum whose `_missing_` hook mints a member only for names the
# platform registry already knows; the name below is registered when Hermes
# discovers this plugin, which is not guaranteed to have happened when this
# module is first imported (tests import it standalone). Resolving here would
# raise ValueError.
#
# This replaced `Platform('api_server')`. That hijack collided with Hermes
# core's own api_server platform — core keys its adapter registry by platform
# value, so one silently overwrote the other and replies went to the wrong
# adapter (the phone typed forever). Requires Hermes >= 0.21.0, which accepts
# runtime-registered plugin platform names.

# Reconnect backoff bounds (seconds). The relay rolls on every deploy and the
# WS can drop on any network blip — the supervisor loop reconnects forever.
_RECONNECT_INITIAL = 1.0
_RECONNECT_MAX = 30.0

# Long-lived viewer holds, one per continued local- session (#135). Way beyond
# any real phone usage; past it new sessions fall back to the per-turn shape.
_LOCAL_VIEWER_LIMIT = 32


class _LocalViewerEntry:
    """One held owner connection: the session's subscriber seat (#135)."""

    __slots__ = ("session_id", "task", "ready")

    def __init__(self, session_id: str) -> None:
        self.session_id = session_id
        self.task: "Optional[asyncio.Task]" = None
        self.ready = asyncio.Event()

# Fallback ceiling on the durable-queue replay window (#41, seconds).
#
# `seq` in a live frame's envelope is relay-supplied, plaintext and
# unauthenticated — the relay holds no PSK. Gating allow_stale purely on "seq
# is present" would let a malicious/compromised relay resend an old captured
# frame with a fabricated seq at ANY time, permanently bypassing the 60s
# replay-defense window (the nonce cache is only 256 entries and resets on
# every gateway restart, so it alone doesn't stop this).
#
# The window is normally closed by the relay's explicit `backlog_done` marker
# (server/ws.ts), which scopes allow_stale to a genuine replay rather than to
# a guessed interval. This bound exists only for a relay old enough not to
# send that marker: without it `_backlog_open` would stay open for the whole
# life of the connection, which is worse than the timed window it replaces.
#
# Generous relative to one page (REPLAY_PAGE_LIMIT in server/ws.ts) of small
# JSON frames over a live WS.
_INBOUND_REPLAY_GRACE_S = 30.0

# Interactive-controls prompt lifetime (#42), seconds — mirrors upstream
# tools.slash_confirm.resolve's own default `timeout=300`. Embedded in every
# `prompt` frame as an ABSOLUTE `expires_at` (epoch ms), not a relative
# duration: a prompt frame durably queued while the phone was offline
# (#41's inbound_messages/replay path) would otherwise look fresh for
# another full window after a delayed replay, since ts is stripped by
# open_frame() after use. Comparing wall-clock against an absolute deadline
# sidesteps that entirely.
_PROMPT_TIMEOUT_S = 300.0

# Host locales/en.yaml `gateway.clarify.hint_multi` — local copy so we do not
# pull hermes i18n into the bridge for one string.
_CLARIFY_HINT_MULTI = (
    'Multiple selections allowed — reply with the numbers separated by commas '
    'or spaces (e.g. "1, 3"), the option text, or your own answer.'
)


def _require(params: Dict[str, Any], key: str, error: str) -> str:
    """Return params[key] as a stripped non-empty string, or raise _RpcError(error)."""
    value = str(params.get(key, "")).strip()
    if not value:
        raise _RpcError(error)
    return value


def _redact_sensitive_text(value: str, *, connector: bool = False) -> str:
    if connector:
        value = re.sub(r"(?i)(https?://|file://|ssh://)\S+", "[redacted]", value)
        return re.sub(
            r"(?i)(token|secret|password|authorization|api[_-]?key)(\s*[:=]\s*)(?:bearer\s+)?[^\s,;]+",
            r"\1\2[redacted]", value,
        )
    value = re.sub(r"(?i)https?://[^\s/@:]+:[^\s/@]+@\S+", "[redacted-url]", value)
    value = re.sub(r"(?i)(https?://)\S+", r"\1[redacted-url]", value)
    return re.sub(r"(?i)(bearer\s+|(?:api[_-]?key|token|secret|password)\s*[:=]\s*)[^\s,;]+", r"\1[redacted]", value)


# Bot policy (flag/list/auth/projection) lives in bots_policy (#84 J).
# Forever-chat constants live in bot_chats — import there, not re-export.


# Hermes memory files — entries separated by "\n§\n"; ids are content hashes.
# MEMORY.md is general declarative memory; USER.md is what Hermes has learned
# about the user specifically (tools/memory_tool.py) — a distinct file, not a
# section within MEMORY.md. #49's memory view merges both (tagged by source).
_MEMORY_PATH = os.path.join(os.path.expanduser("~"), ".hermes", "memories", "MEMORY.md")
_USER_MD_PATH = os.path.join(os.path.expanduser("~"), ".hermes", "memories", "USER.md")
_AGENTS_SUBCALL_TIMEOUT = 3.0

# Local cache for decrypted inbound attachments (PRD_Features.md §2.3) — same
# "platforms/<name>/media" convention other adapters use for downloaded media
# (see gateway/platforms/whatsapp_cloud.py's _INBOUND_MEDIA_CACHE), just
# built directly since hermes_bridge has no legacy path to migrate from.
_INBOUND_MEDIA_DIR = os.path.join(
    os.path.expanduser("~"), ".hermes", "platforms", "hermes_bridge", "media"
)

# Hermes transcription rejects a file whose suffix is not in this set
# ("Unsupported format: ."). The phone labels a voice note "Voice message"
# and declares audio/m4a, which the stdlib mimetypes table does not know,
# so the cache name has to grow a suffix from the MIME type or the container.
_HERMES_AUDIO_EXTENSIONS = frozenset({
    ".aac", ".caf", ".flac", ".m4a", ".mp3", ".mp4", ".mpeg",
    ".mpga", ".oga", ".ogg", ".opus", ".wav", ".webm",
})
_MIME_TO_AUDIO_EXTENSION = {
    "audio/m4a": ".m4a",
    "audio/x-m4a": ".m4a",
    "audio/mp4": ".m4a",
    "audio/aac": ".aac",
    "audio/x-aac": ".aac",
    "audio/mpeg": ".mp3",
    "audio/mp3": ".mp3",
    "audio/wav": ".wav",
    "audio/x-wav": ".wav",
    "audio/wave": ".wav",
    "audio/ogg": ".ogg",
    "audio/opus": ".opus",
    "audio/webm": ".webm",
    "audio/flac": ".flac",
    "audio/x-flac": ".flac",
    "audio/x-caf": ".caf",
    "audio/mpga": ".mpga",
}
_M4A_BRANDS = frozenset({b"M4A ", b"M4B ", b"M4P "})


def _recognized_filename_extension(ext: str) -> bool:
    """True when `ext` (including the dot) is already a usable storage suffix."""
    if not ext or ext == ".":
        return False
    if ext in _HERMES_AUDIO_EXTENSIONS:
        return True
    return mimetypes.guess_type(f"file{ext}")[0] is not None


def _sniff_audio_extension(data: bytes) -> Optional[str]:
    """Container sniff used only when the MIME type does not name a suffix."""
    if len(data) >= 12 and data[4:8] == b"ftyp" and data[8:12] in _M4A_BRANDS:
        return ".m4a"
    if data.startswith(b"ID3"):
        return ".mp3"
    if len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] == b"WAVE":
        return ".wav"
    if data.startswith(b"OggS"):
        return ".ogg"
    if data.startswith(b"fLaC"):
        return ".flac"
    return None


def _extension_for_attachment(mime: str, data: bytes) -> str:
    base = mime.split(";")[0].strip().lower()
    mapped = _MIME_TO_AUDIO_EXTENSION.get(base)
    if mapped:
        return mapped
    if base in ("", "application/octet-stream", "binary/octet-stream"):
        return _sniff_audio_extension(data) or ".bin"
    guessed = mimetypes.guess_extension(base)
    if guessed:
        return guessed
    return _sniff_audio_extension(data) or ".bin"


def _inbound_attachment_filename(
    blob_id: str, name: Any, mime: str, data: bytes
) -> str:
    """Cache basename: `{blob_id}_{label}`. A display label with no real
    suffix (the voice-note label "Voice message") gets one from the MIME
    type, then from the container bytes."""
    label = str(name).strip() if name else ""
    if not label:
        label = blob_id
    ext = os.path.splitext(label)[1].lower()
    if not _recognized_filename_extension(ext):
        suffix = _extension_for_attachment(mime, data)
        if not label.lower().endswith(suffix):
            label = f"{label}{suffix}"
    return f"{blob_id}_{label}"


# Durable-queue reconnect cursor (#41) — the highest phone->gateway `seq` this
# adapter has successfully dispatched, so a process restart resumes replay
# from where it left off instead of redoing (or worse, silently skipping) the
# whole backlog. One file per profile_id — cheap isolation even though today's
# one-process-one-profile model likely doesn't need it (see ADR-0004).
_INBOUND_CURSOR_DIR = os.path.join(os.path.expanduser("~"), ".hermes", "platforms", "hermes_bridge")


class _RelayIdentity(NamedTuple):
    relay_url: str
    profile_id: str
    api_key: str


_RELAY_ENV_KEYS = ("HERMES_BRIDGE_RELAY_URL", "HERMES_BRIDGE_PROFILE_ID", "HERMES_BRIDGE_API_KEY")


def _relay_identity() -> _RelayIdentity:
    """Relay credentials from the Hermes home the PSK is loaded from.

    A multiplexed gateway builds one adapter per profile in that profile's
    scope, but it scopes only ``get_hermes_home()`` and ``get_secret()``, not
    ``os.environ``. Raw ``os.getenv`` made every secondary profile connect
    as the launch profile with its own (different) PSK: extra relay sockets
    that could not decrypt anything and hid a sleeping laptop from the phone.
    Only the launch profile may fall back to the process environment.
    """
    launch_home = Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes")
    try:
        from hermes_constants import get_hermes_home

        home = Path(get_hermes_home())
    except (ImportError, RuntimeError):
        home = launch_home
    file_values = read_env(home / ".env")
    is_launch = home.expanduser().resolve() == launch_home.expanduser().resolve()
    values = [
        (os.getenv(key) or file_values.get(key, "")) if is_launch else file_values.get(key, "")
        for key in _RELAY_ENV_KEYS
    ]
    return _RelayIdentity(*values)


# Process-wide, not module-wide: a multiplexed gateway imports this plugin once
# per profile home (hermes_bridge__home_<hash>), so module globals are not shared.
# `owners`: relay profile_id -> the adapter that owns its relay socket.
# `keep_awake`: macOS idle-sleep assertion held while any relay socket is owned.
# A Mac on battery idle-sleeps after a minute by default, and the phone's RPCs
# then time out against a frozen gateway. `-w <pid>` ends it with this process;
# a closed lid still sleeps.
_PROCESS_STATE = sys.modules.setdefault(
    "_hermes_bridge_process_state", types.ModuleType("_hermes_bridge_process_state")
)
if not hasattr(_PROCESS_STATE, "owners"):
    _PROCESS_STATE.owners = {}
    _PROCESS_STATE.keep_awake = None


def _claim_relay_profile(adapter: Any) -> bool:
    state = _PROCESS_STATE
    owner = state.owners.setdefault(adapter._profile_id, adapter)
    if owner is not adapter:
        return False
    if sys.platform == "darwin" and (state.keep_awake is None or state.keep_awake.poll() is not None):
        try:
            state.keep_awake = subprocess.Popen(
                ["caffeinate", "-i", "-w", str(os.getpid())],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except OSError as exc:
            logger.warning("[hermes_bridge] could not hold the Mac awake: %s", exc)
    return True


def _release_relay_profile(adapter: Any) -> None:
    state = _PROCESS_STATE
    if state.owners.get(adapter._profile_id) is adapter:
        del state.owners[adapter._profile_id]
    if not state.owners and state.keep_awake is not None:
        state.keep_awake.terminate()
        state.keep_awake = None


def _inbound_cursor_path(profile_id: str) -> str:
    return os.path.join(_INBOUND_CURSOR_DIR, f"inbound_cursor_{profile_id}.txt")


def _read_inbound_cursor(profile_id: str) -> int:
    """Return the persisted cursor, or 0 if absent/corrupt (replay-from-start —
    safe: the phone->gateway path fails open the same way #40's op discovery
    does, and a duplicate re-dispatch is bounded and handled by the caller)."""
    try:
        with open(_inbound_cursor_path(profile_id), "r", encoding="utf-8") as f:
            return int(f.read().strip())
    except (OSError, ValueError):
        return 0


def _write_inbound_cursor(profile_id: str, seq: int) -> None:
    try:
        os.makedirs(_INBOUND_CURSOR_DIR, exist_ok=True)
        with open(_inbound_cursor_path(profile_id), "w", encoding="utf-8") as f:
            f.write(str(seq))
    except OSError as exc:
        logger.warning("[hermes_bridge] failed to persist inbound cursor: %s", exc)


def _memory_entry_id(content: str) -> str:
    return hashlib.sha256(content.encode()).hexdigest()[:16]


def _read_entries(path: str) -> List[str]:
    """Return the non-empty '\n§\n'-separated entries of a memory-style file
    (MEMORY.md or USER.md — same format, see _memory_entry_id doc comment
    above). Raises FileNotFoundError."""
    with open(path, "r", encoding="utf-8") as f:
        raw = f.read()
    return [e.strip() for e in raw.split("\n§\n") if e.strip()]


def _diff_new_pending(
    current: List[Dict[str, Any]], subsystem: str, seen: set
) -> List[Dict[str, Any]]:
    """Return records in `current` not yet present in `seen`, adding their
    (subsystem, id) keys to `seen` as a side effect either way. Pulled out of
    _poll_pending_writes as a plain sync function so the diff logic — the
    only genuinely novel part of that loop — is unit-testable without an
    event loop."""
    new_records = []
    for rec in current:
        key = (subsystem, rec.get("id", ""))
        if key in seen:
            continue
        seen.add(key)
        new_records.append(rec)
    return new_records


# Hermes `/v1/runs/{id}/events` writes `_sse_frame(event)` with no SSE
# `event:` field — the type lives inside the JSON body as `{"event": "..."}`.
# The adapter's SSE parser still accepts a named `event:` line if one appears.
_RUN_TERMINAL_EVENTS = frozenset({"run.completed", "run.error", "run.stopped", "run.failed"})
_APPROVAL_RESOLVED_EVENTS = frozenset({"approval.responded", "approval.resolved"})


def _run_sse_event_type(parsed: Dict[str, Any]) -> str:
    """Return the run-event type from one parsed SSE frame (`current` dict)."""
    named = parsed.get("event")
    if named:
        return str(named)
    event_data = parsed.get("data")
    if isinstance(event_data, dict) and event_data.get("event"):
        return str(event_data["event"])
    return "unknown"


def _approval_id_from_event(run_id: str, event_data: Dict[str, Any]) -> str:
    """Stable id for a pending approval. Hermes' notify payload has
    `request_id` (minted on `_ApprovalEntry`); `approval_id`/`id` if a
    future core version adds them; otherwise the owning run_id."""
    return str(
        event_data.get("approval_id")
        or event_data.get("id")
        or event_data.get("request_id")
        or run_id
    ).strip() or run_id


def _approval_timestamp_ms(event_data: Dict[str, Any]) -> int:
    raw = event_data.get("timestamp", event_data.get("ts", time.time()))
    try:
        ts = float(raw)
    except (TypeError, ValueError):
        ts = time.time()
    return int(ts * 1000) if ts < 1e12 else int(ts)


def _pending_summary(rec: Dict[str, Any]) -> Dict[str, Any]:
    """Shape a tools.write_approval pending record for the mobile Approvals tab.

    Memory entries are small (~200 chars, per PRD_Features.md §2.7) so the
    full content is inlined for the phone's preview — no separate diff call
    needed. Skill payloads can be 10-100KB; omit content here and let the
    phone fetch it on demand via the skills.diff RPC (mirrors the gateway's
    own chat-bubble truncation in gateway/slash_commands.py
    _handle_skills_command — full content is never worth pushing over the
    wire until the user actually asks to see it).
    """
    payload = rec.get("payload") or {}
    return {
        "id": rec.get("id", ""),
        "summary": rec.get("summary", ""),
        "origin": rec.get("origin", "foreground"),
        "created_at": rec.get("created_at", 0),
        "content": payload.get("content") if rec.get("subsystem") == "memory" else None,
    }


class HermesBridgeAdapter(BasePlatformAdapter):
    """Connects Hermes Agent to the HermLink relay via outbound WebSocket.

    The adapter dials out to the relay — no inbound port needed, no NAT issues.
    Mobile sends messages via POST /api/relay/message → relay → this WS.
    Hermes responses go the other way: send() → WS → relay → SSE → mobile.

    Messages are E2E-encrypted with a profile-scoped symmetric PSK (XChaCha20-Poly1305).
    The relay only ever sees base64 ciphertext — never plaintext content.
    PSK must be generated via 'hermes gateway pair' and stored at ~/.hermes/psk.
    """

    supports_code_blocks = True

    def __init__(self, config):
        super().__init__(config, Platform(PLATFORM_NAME))
        self._ws = None
        self._run_task: Optional[asyncio.Task] = None
        self._should_run = False
        identity = _relay_identity()
        self._relay_url: str = identity.relay_url or "ws://localhost:8082"
        self._profile_id: str = identity.profile_id
        self._api_key: str = identity.api_key
        self._psk: bytes = load_psk()  # raises RuntimeError if absent — hard fail on startup
        self._rpc_dispatcher = OperationDispatcher(self)
        # run_id → asyncio.Task; cancelled on disconnect or runs.stop.
        self._active_run_tasks: Dict[str, asyncio.Task] = {}
        # approval_id → {id, run_id, message, timestamp, command, choices}.
        # Populated from approval.request SSE frames on runs this adapter
        # started; evicted on resolve or run completion. Backs approvals.list
        # — Hermes has no aggregate GET /v1/approvals.
        self._pending_approvals: Dict[str, Dict[str, Any]] = {}
        # Hermes dashboard session token — extracted from the SPA HTML on first
        # API call. Per-process ephemeral; refreshed when a request 401s.
        # Hermes' localhost REST API — port discovery, session token, requests
        # and (when nothing else serves it) the backend process. See local_api.py.
        self._api = LocalApi()
        # Background poll for newly staged memory/skill writes (PRD_Features.md
        # §2.7) — see _poll_pending_writes for why this is polling, not a push.
        self._approval_poll_task: Optional[asyncio.Task] = None
        # Capability handshake received from the relay on this connection (#40).
        # None means "no hello has arrived yet on this connection" — distinct
        # from an empty-ops descriptor, and reset on every reconnect since a
        # descriptor is scoped to one live connection. See _supports().
        self._descriptor: Optional[CapabilityDescriptor] = None
        # Durable phone->gateway queue (#41). `_inbound_cursor` is disk-
        # persisted (survives a process restart); `_inbound_seen_seq` is an
        # in-memory high-water mark reset every reconnect — it absorbs the
        # brief backlog/live overlap window server/ws.ts's replay-then-flush
        # can produce, cheaply, without a persisted seen-id set.
        self._inbound_cursor: int = _read_inbound_cursor(self._profile_id)
        self._inbound_seen_seq: int = 0
        # Whether a backlog replay is still in progress on this connection —
        # gates allow_stale, see _replay_window_open. Closed by the relay's
        # `backlog_done` marker, or by _INBOUND_REPLAY_GRACE_S for a relay too
        # old to send one.
        self._backlog_open: bool = False
        # Wall-clock timestamp of the current connection (set in _connect_ws)
        # — the fallback ceiling for the above.
        self._ws_connected_at: float = 0.0
        # Interactive controls (#42): prompt_id (our own, minted in
        # _mint_prompt) -> {"kind": "approval"|"slash_confirm"|"clarify", ...
        # whatever Hermes-core-side identifiers _consume_prompt_response needs
        # to resolve it}. In-memory only — a prompt outstanding across a
        # gateway restart just times out client-side (computeStatus in
        # lib/controls.ts) rather than resolving; accepted, same tradeoff as
        # every other in-process-only Hermes core pending-state dict
        # (tools.approval._gateway_queues, tools.slash_confirm, etc. are
        # themselves in-memory too).
        self._pending_prompts: Dict[str, _PendingPrompt] = {}
        # msg_ids of streamed replies whose preview went out but whose
        # terminal edit_message(finalize=True) has not landed yet. A streaming
        # preview is deliberately not persisted, so if the stream dies before
        # finalize nothing else ever will — see edit_message's flush.
        self._stream_pending: set = set()
        # Streaming msg_id -> phone-authored message id it answers. edit_message
        # receives only the streaming id, so preserve reply correlation from
        # the initial send through every replacement/final frame.
        self._stream_reply_to: Dict[str, str] = {}
        self._stream_session_id: Dict[str, str] = {}
        self._message_session_id: Dict[str, str] = {}
        self._message_reply_to: Dict[str, str] = {}
        self._message_revisions: Dict[str, int] = {}
        self._thread_phone_session: Dict[str, str] = {}
        self._thread_core_profile: Dict[str, str] = _load_thread_core_profiles(self._profile_id)
        # Phone chat that last drove the legacy bare DM key (no thread_id). Persisted so
        # goal continuations after a gateway restart still route to that chat — never stamp
        # Agent inbox ids (agent:…).
        self._bare_key_phone_session: Optional[str] = _load_bare_key_phone_session(self._profile_id)
        # Phone-advertised streaming TTS playback (client.capabilities). Old phones
        # never call it → False → core keeps whole-file send_voice.
        self._client_streaming_tts: bool = False
        # Phone-advertised live tool progress for continued Local chat turns
        # (#153, client.capabilities tool_progress). Old phones → no frames.
        self._client_tool_progress: bool = False
        # handle id → StreamingTtsState for concurrent write serialization.
        self._tts_streams: Dict[str, StreamingTtsState] = {}
        # Cap: one live host-dictation session per chat (keyed by stream_id).
        self._stt_sessions: Dict[str, LiveSttSession] = {}
        # One-shot fork context is intentionally in memory; a bridge restart drops it.
        self._pending_handoffs: Dict[str, str] = {}
        self._active_threads: set = set()
        # Local JSON-RPC door to Hermes' /api/ws. Isolated from the relay
        # socket and opened lazily for Bot and connector health operations.
        self._local_ws = None
        self._local_ws_reader: Optional[asyncio.Task] = None
        self._local_ws_pending: Dict[int, asyncio.Future] = {}
        self._local_ws_lock: Optional[asyncio.Lock] = None
        self._local_ws_next_id: int = 1
        # Opaque chat token → {name, stored_id, runtime_handle, run_id, …}.
        # Phone never sees either Hermes session id.
        self._bot_chats: Dict[str, Dict[str, Any]] = {}
        # Opaque child ref → {chat, runtime_handle, subagent_id}. Phone never
        # sees recyclable upstream child ids (see bot_subagents.py).
        self._subagent_refs: Dict[str, Dict[str, Any]] = {}
        # Cached subagent.list/tail support; cleared on disconnect.
        self._subagent_caps: Optional[Dict[str, Any]] = None
        # Opaque room handle → {room_id, name, opened_at}. Phone owns seq
        # cursor (#84 H). Cleared on disconnect /
        # Laptop switch so matching names on another Laptop never substitute.
        self._room_handles: Dict[str, Dict[str, Any]] = {}
        self._room_caps: Optional[Dict[str, Any]] = None
        self._bot_poll_tasks: Dict[str, asyncio.Task] = {}
        self._bot_notify_task: Optional[asyncio.Task] = None
        self._bot_idle_timeout_s: float = bot_chats._BOT_IDLE_TIMEOUT_S
        self._bot_poll_fast_s: float = bot_chats._BOT_POLL_FAST_S
        self._bot_poll_idle_s: float = bot_chats._BOT_POLL_IDLE_S

    # ------------------------------------------------------------------
    # Abstract methods required by BasePlatformAdapter
    # ------------------------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        # Try once so startup reflects real state, then hand off to a supervisor
        # loop that reconnects with backoff for the gateway's lifetime.
        # ``is_reconnect`` is forwarded by the gateway's reconnection watcher;
        # this adapter runs its own supervisor loop so the flag is informational.
        self._should_run = True
        if is_reconnect and self._run_task is not None and not self._run_task.done():
            # Supervisor already owns reconnection — just report current state.
            return self._ws is not None
        if not self._profile_id:
            logger.error("[hermes_bridge] this profile is not paired (no HERMES_BRIDGE_PROFILE_ID in its .env)")
            return False
        if not _claim_relay_profile(self):
            logger.error(
                "[hermes_bridge] another adapter in this process already serves relay profile %s — "
                "not opening a second socket",
                self._profile_id,
            )
            return False
        await self._api.start()
        ok = await self._connect_ws()
        self._run_task = asyncio.ensure_future(self._run_loop())
        if self._approval_poll_task is None or self._approval_poll_task.done():
            self._approval_poll_task = asyncio.ensure_future(self._poll_pending_writes())
        self._ensure_bot_notify_observer()
        return ok

    async def _connect_ws(self) -> bool:
        url = f"{self._relay_url}/ws/hermes/{self._profile_id}"
        params = []
        if self._api_key:
            params.append(f"api_key={self._api_key}")
        # Durable-queue replay (#41) — sent unconditionally on every connect,
        # old relays ignore an unrecognized query param, so no capability
        # check is needed before sending it (supports_replay is descriptor-
        # parity-only, see capability.py).
        params.append(f"since={self._inbound_cursor}")
        if params:
            url += "?" + "&".join(params)
        try:
            # ping_interval keeps the connection alive through idle proxies and
            # surfaces a dead peer quickly so the supervisor can reconnect.
            self._ws = await websockets.connect(url, ping_interval=20, ping_timeout=20)
            self._running = True
            # Durable-queue replay (#41): a replay is expected from here until
            # the relay's `backlog_done` marker — see _replay_window_open.
            self._backlog_open = True
            self._ws_connected_at = time.time()
            redacted = url.split("?")[0]  # strip query — don't leak api_key
            logger.info("[hermes_bridge] connected to relay: %s", redacted)
            return True
        except Exception as exc:
            logger.error("[hermes_bridge] connect failed: %s", exc)
            self._ws = None
            self._running = False
            return False

    async def _run_loop(self) -> None:
        """Supervisor: keep a live WS to the relay, reconnecting with backoff."""
        backoff = _RECONNECT_INITIAL
        while self._should_run:
            if self._ws is None:
                if not await self._connect_ws():
                    await asyncio.sleep(backoff * (0.8 + 0.4 * random.random()))
                    backoff = min(backoff * 2, _RECONNECT_MAX)
                    continue
                backoff = _RECONNECT_INITIAL
            # Consume until the connection drops, then loop to reconnect.
            await self._receive_loop()
            self._ws = None
            self._running = False
            # A descriptor is scoped to one connection — the next connect gets
            # a fresh hello (or none, if talking to a relay predating #40).
            self._descriptor = None
            # Phone must re-advertise after reconnect; don't keep a stale flag.
            self._client_streaming_tts = False
            self._client_tool_progress = False
            await self._cancel_all_stt_sessions("phone_disconnected")
            await self._release_local_viewers()
            # The high-water mark is connection-scoped (#41) — the next
            # connect's replay starts fresh from `_inbound_cursor` (durable),
            # so a seq the relay legitimately resends must not be rejected as
            # already-seen from the PREVIOUS connection's state.
            self._inbound_seen_seq = 0
            # Any stream still awaiting its finalize died with the socket. The
            # flush in edit_message already ran for whichever edit failed.
            for message_id in list(self._stream_pending):
                self._clear_stream_edit(message_id)
            self._stream_pending.clear()
            self._stream_reply_to.clear()
            self._stream_session_id.clear()
            if self._should_run:
                logger.info("[hermes_bridge] reconnecting to relay…")
                await asyncio.sleep(backoff * (0.8 + 0.4 * random.random()))
                backoff = min(backoff * 2, _RECONNECT_MAX)

    def _supports(self, op: str) -> bool:
        """Whether the relay supports outbound op ``op``.

        Two fail-open layers, both intentional (#40):
        - If a descriptor was received this connection, defer entirely to its
          own fail-open rule (CapabilityDescriptor.supports_op) — an empty
          ``supported_ops`` there means the relay predates the field.
        - If NO descriptor has arrived at all (a relay predating #40 that
          never sends a hello frame), assume the same legacy op set directly.
        """
        if self._descriptor is not None:
            return self._descriptor.supports_op(op)
        return op in CapabilityDescriptor.LEGACY_OPS

    async def disconnect(self) -> None:
        _release_relay_profile(self)
        self._should_run = False
        self._running = False
        for task in list(self._active_run_tasks.values()):
            task.cancel()
        self._active_run_tasks.clear()
        owner_tasks = list(getattr(self, "_local_owner_tasks", {}).values())
        for task in owner_tasks:
            if not task.done():
                task.cancel()
        if owner_tasks:
            await asyncio.gather(*owner_tasks, return_exceptions=True)
        if self._run_task:
            self._run_task.cancel()
            try:
                await self._run_task
            except asyncio.CancelledError:
                pass
            self._run_task = None
        if self._approval_poll_task:
            self._approval_poll_task.cancel()
            try:
                await self._approval_poll_task
            except asyncio.CancelledError:
                pass
            self._approval_poll_task = None
        self._stop_bot_notify_observer()
        if self._bot_notify_task:
            try:
                await self._bot_notify_task
            except (asyncio.CancelledError, Exception):
                pass
            self._bot_notify_task = None
        await self._cancel_all_stt_sessions("phone_disconnected")
        self._client_streaming_tts = False
        self._client_tool_progress = False
        await self._release_local_viewers()
        if self._ws:
            await self._ws.close()
            self._ws = None
        await self._api.stop()
        bot_chats.clear_chats(self)
        if hasattr(self, "_subagent_refs"):
            self._subagent_refs.clear()
        self._subagent_caps = None
        bot_rooms.clear_handles(self)
        await self._close_local_ws()
        logger.info("[hermes_bridge] disconnected")

    async def _deliver(
        self,
        msg_id: str,
        payload: Dict[str, Any],
        *,
        category: Optional[str] = None,
        durable: bool = True,
    ) -> SendResult:
        """Seal one outbound payload, push it live if a socket is up, and
        persist it to the relay's durable buffer.

        The single path for send(), edit_message() and _send_prompt(), which
        each carried their own copy of this ladder and disagreed about the
        failure arms. Every disagreement was a loss hole: all three refused
        outright when ``_ws`` was None, so a message minted while the
        connection was down was dropped without ever being persisted. seal()
        needs no socket, so the frame can always be built and always enqueued.

        ``success`` means "the phone will get this", not "the live send
        worked": a durably-enqueued message is recoverable through GET
        /api/relay/pending. ``retryable`` follows the same rule — SendResult's
        contract is that the base class retries on it, which would duplicate a
        message that is already in the durable queue.
        """
        try:
            frame = seal(self._profile_id, "out", payload, self._psk)
        except Exception as exc:
            return SendResult(success=False, error=str(exc))

        live_ok = False
        live_error: Optional[str] = "not_connected"
        if self._ws is not None:
            try:
                await self._ws.send(frame)
                live_ok = True
                live_error = None
            except ConnectionClosed as exc:
                # Supervisor will reconnect; the durable enqueue below is what
                # keeps this particular message from being lost meanwhile.
                live_error = str(exc)
            except Exception as exc:
                # Not a transport drop — persisting would not help.
                return SendResult(success=False, error=str(exc))

        durable_ok = False
        if durable:
            durable_ok = await self._enqueue_durable(msg_id, frame, category=category)

        delivered = live_ok or durable_ok
        return SendResult(
            success=delivered,
            message_id=msg_id,
            error=None if delivered else (live_error or "enqueue_failed"),
            retryable=not delivered,
        )

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        attachments: Optional[List[Dict[str, Any]]] = None,
    ) -> SendResult:
        # Test harnesses and older adapters may construct instances without
        # running __init__; keep these optional correlation caches lazy-safe.
        self._message_revisions = getattr(self, "_message_revisions", {})
        self._message_session_id = getattr(self, "_message_session_id", {})
        self._message_reply_to = getattr(self, "_message_reply_to", {})
        # Stable id shared by the live frame and the durable-inbox row — lets the
        # phone dedup the same message arriving via both paths (see
        # /api/relay/enqueue+api.ts, lib/pending-sync.ts).
        msg_id = str(uuid.uuid4())
        # Hermes core's DeliveryRouter (gateway/delivery.py) passes `job_id` in
        # metadata for cron/scheduled-job sends and omits it for interactive
        # replies (which instead carry thread/reply-routing keys, if any). No
        # dedicated "origin" flag exists upstream — job_id's presence is the
        # only reliable signal. The phone uses this to route the message to a
        # dedicated "Agent" inbox session instead of whatever chat is open.
        # Board events carry no job_id, but they are unsolicited in exactly the
        # same sense: no Hermes session and no triggering user message. Keep
        # the marker distinct so the cron-owner lookup below (which would RPC
        # on a job that does not exist) is never reached for them.
        is_unsolicited = bool(metadata and "job_id" in metadata)
        core_profile = None
        if is_unsolicited:
            owner = metadata.get("profile") or metadata.get("profile_name")
            if isinstance(owner, str) and owner.strip():
                core_profile = owner.strip()
            else:
                job_id = metadata.get("job_id")
                if isinstance(job_id, str) and job_id:
                    try:
                        jobs = await self._rpc_cron_list({})
                        job = next(
                            (row for row in jobs if isinstance(row, dict) and str(row.get("id")) == job_id),
                            None,
                        )
                        owner = (job or {}).get("profile") or (job or {}).get("profile_name")
                        if isinstance(owner, str) and owner.strip():
                            core_profile = owner.strip()
                    except Exception as exc:
                        logger.debug("Failed to look up cron owner for job %s: %s", job_id, exc)
        # GatewayStreamConsumer tags the FIRST message of a streamed reply
        # with metadata["expect_edits"]=True (gateway/stream_consumer.py
        # _send_new_chunk) — it's a live preview that will be progressively
        # rewritten via edit_message() below, not a complete message worth
        # persisting yet. Skip durable enqueue for it; the terminal
        # edit_message(finalize=True) call durably enqueues the real content.
        # Returning message_id=msg_id here is what lets the stream consumer
        # discover we support editing at all (see edit_message()) — without
        # it, GatewayStreamConsumer treats us as edit-incapable and falls
        # back to sending the complete answer as a second, separate message.
        edit_requested = bool(metadata and metadata.get("expect_edits"))
        # Fold in relay capability (#40): GatewayStreamConsumer asking for
        # streaming doesn't mean THIS relay can do edit-based streaming — an
        # old/limited relay that never advertised (or fails-open to lack)
        # the "edit" op must be treated as edit-incapable regardless of what
        # was requested, or a later edit_message() call would silently no-op
        # against a message the phone already rendered as final.
        expect_edits = edit_requested and self._supports("edit")

        payload: Dict[str, Any] = {"role": "assistant", "content": content, "msg_id": msg_id}
        if reply_to:
            payload["reply_to"] = reply_to
        if expect_edits:
            # The seed is already a live preview. Without this marker the
            # phone classifies and persists the partial text as a final reply.
            payload["edit"] = True
            payload["rev"] = 0
        if is_unsolicited:
            payload["unsolicited"] = True
            if core_profile:
                payload["core_profile"] = core_profile
        thread_id = metadata.get("thread_id") if metadata else None
        outbound_session_id = self._outbound_phone_session_id(
            thread_id, is_unsolicited=is_unsolicited
        )
        if outbound_session_id:
            payload["session_id"] = outbound_session_id
            _remember_bounded(
                self._message_session_id, msg_id, outbound_session_id, _MESSAGE_SESSION_LIMIT
            )
            if (
                isinstance(thread_id, str)
                and thread_id
                and is_continuation_thread(thread_id)
                and thread_id not in self._thread_phone_session
            ):
                _remember_bounded(
                    self._thread_phone_session,
                    thread_id,
                    outbound_session_id,
                    _THREAD_PHONE_SESSION_LIMIT,
                )
        if reply_to:
            self._message_reply_to[msg_id] = reply_to
        while len(self._message_reply_to) > _MESSAGE_REPLY_TO_LIMIT:
            oldest = next(iter(self._message_reply_to))
            self._message_revisions.pop(oldest, None)
            self._message_session_id.pop(oldest, None)
            self._message_reply_to.pop(oldest, None)
        if attachments:
            payload["attachments"] = attachments

        # `durable` is the semantic authority on "a real message worth
        # persisting + notifying" — `_send_run_event` streaming frames never
        # come through here at all, and a streaming preview is not a complete
        # message: it gets rewritten by edit_message() and is persisted by the
        # terminal finalize instead. Unsolicited sends carry no category
        # (#50) — the phone files those in a per-profile inbox session.
        result = await self._deliver(
            msg_id,
            payload,
            category=None if is_unsolicited else "turn_complete",
            durable=not expect_edits,
        )
        if not result.success:
            return result
        if expect_edits:
            self._init_stream_edits()
            self._record_stream_edit(msg_id, content, 0)
            self._stream_pending.add(msg_id)
            if reply_to:
                self._stream_reply_to[msg_id] = reply_to
            if outbound_session_id:
                self._stream_session_id[msg_id] = outbound_session_id
        # message_id=None — ONLY when editing was requested but this relay
        # can't do it — is the signal GatewayStreamConsumer reads as
        # "edit-incapable"; it then sends the complete answer as a fresh
        # message instead of calling edit_message() later. A normal
        # (non-streaming) send is unaffected: edit_requested is False, so
        # message_id is always msg_id.
        return SendResult(
            success=True,
            message_id=msg_id if (not edit_requested or expect_edits) else None,
        )

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Progressively rewrite a streamed reply in place (PRD_Features.md §2.2).

        GatewayStreamConsumer calls this repeatedly with the FULL accumulated
        text so far (edit semantics — each call replaces, not appends) for the
        message ``send()`` started via the ``expect_edits`` preview above.
        ``finalize=True`` on the last call marks the reply complete.

        The phone recognizes an update to the same ``msg_id`` via the `edit`
        flag on the sealed frame (lib/crypto.ts MessagePayload) and renders it
        into the existing streaming-preview bubble instead of inserting a new
        message; `final` commits it like a normal reply once the stream ends.
        """
        self._message_revisions = getattr(self, "_message_revisions", {})
        self._message_session_id = getattr(self, "_message_session_id", {})
        self._message_reply_to = getattr(self, "_message_reply_to", {})
        if not self._supports("edit"):
            # send() already refused to advertise edit-capability for this
            # relay (message_id=None), so GatewayStreamConsumer shouldn't be
            # calling this — but guard it directly rather than silently
            # sending a frame the relay/phone pairing may not expect.
            return SendResult(success=False, error="edit_unsupported")

        if message_id not in self._stream_pending:
            revision = self._message_revisions.get(message_id, 0) + 1
            self._message_revisions[message_id] = revision
            while len(self._message_revisions) > 512:
                oldest = next(iter(self._message_revisions))
                self._message_revisions.pop(oldest, None)
                self._message_session_id.pop(oldest, None)
                self._message_reply_to.pop(oldest, None)
            payload: Dict[str, Any] = {
                "role": "assistant",
                "msg_id": f"{message_id}#r{revision}",
                "replaces": message_id,
                "content": content,
            }
            reply_to = self._message_reply_to.get(message_id)
            session_id = self._message_session_id.get(message_id)
            if reply_to:
                payload["reply_to"] = reply_to
            if session_id:
                payload["session_id"] = session_id
            return await self._deliver(payload["msg_id"], payload, category=None, durable=True)

        self._init_stream_edits()
        if finalize:
            task = self._stream_flush.pop(message_id, None)
            if task:
                task.cancel()
            self._stream_stash.pop(message_id, None)
        else:
            immediate = self._stream_immediate.pop(message_id, False)
            last_sent = self._stream_last_live.get(message_id)
            if (
                self._ws is not None
                and not immediate
                and last_sent is not None
                and time.monotonic() - last_sent < _LIVE_EDIT_INTERVAL_S
            ):
                self._stream_stash[message_id] = content
                if message_id not in self._stream_flush:
                    self._stream_flush[message_id] = asyncio.create_task(
                        self._flush_stream_edit(message_id)
                    )
                return SendResult(success=True, message_id=message_id)
            task = self._stream_flush.pop(message_id, None)
            if task:
                task.cancel()
            self._stream_stash.pop(message_id, None)

        delta = None if finalize else self._stream_edit_delta(message_id, content)
        payload = self._stream_edit_payload(message_id, content, finalize=finalize, delta=delta)
        if finalize:
            payload["final"] = True
        else:
            # Reserve the delta base before socket I/O can admit another edit.
            self._record_stream_edit(message_id, content, payload["rev"], delta=delta)

        # Only the terminal edit is durable — an intermediate tick is a live
        # preview that the next one replaces.
        result = await self._deliver(
            message_id, payload, category="turn_complete", durable=finalize
        )
        if finalize:
            self._stream_pending.discard(message_id)
            self._stream_reply_to.pop(message_id, None)
            self._stream_session_id.pop(message_id, None)
            self._clear_stream_edit(message_id)
            return result
        if result.success:
            return result

        # The live edit failed, so GatewayStreamConsumer will not call finalize
        # on this message again: its non-flood failure branch
        # (gateway/stream_consumer.py, `Edit failed ... entering fallback
        # mode`) sets _edit_supported=False and switches to a tail-only
        # adapter.send(). Nothing else would ever persist what has streamed so
        # far, so do it here, exactly once. Edits carry the full replacement
        # text rather than a delta, so `content` IS the complete answer to this
        # point — and it must be enqueued once, not per tick, because
        # /api/relay/enqueue returns the existing row for a known msg_id
        # without updating sealed_frame (a partial would stick permanently).
        if message_id in self._stream_pending:
            self._stream_pending.discard(message_id)
            self._stream_reply_to.pop(message_id, None)
            self._stream_session_id.pop(message_id, None)
            logger.warning(
                "[hermes_bridge] stream %s died before finalize — persisting "
                "the %d chars delivered so far",
                message_id[:8],
                len(content),
            )
            self._clear_stream_edit(message_id)
            payload.pop("keep", None)
            payload.pop("append", None)
            payload["content"] = content
            payload["final"] = True
            await self._deliver(message_id, payload, category="turn_complete", durable=True)
        return result

    def _init_stream_edits(self) -> None:
        self._stream_last_live = getattr(self, "_stream_last_live", {})
        self._stream_stash = getattr(self, "_stream_stash", {})
        self._stream_flush = getattr(self, "_stream_flush", {})
        self._stream_immediate = getattr(self, "_stream_immediate", {})
        self._stream_text = getattr(self, "_stream_text", {})
        self._stream_rev = getattr(self, "_stream_rev", {})
        self._stream_utf16_units = getattr(self, "_stream_utf16_units", {})

    def _clear_stream_edit(self, message_id: str) -> None:
        self._init_stream_edits()
        task = self._stream_flush.pop(message_id, None)
        if task:
            task.cancel()
        for values in (
            self._stream_last_live, self._stream_stash, self._stream_immediate,
            self._stream_text, self._stream_rev, self._stream_utf16_units,
        ):
            values.pop(message_id, None)

    def _stream_edit_delta(self, message_id: str, content: str) -> Tuple[int, int]:
        previous = self._stream_text.get(message_id, "")
        previous_units = self._stream_utf16_units.get(message_id)
        if previous_units is None:
            previous_units = _stream_utf16_len(previous)
        return _stream_edit_prefix(previous, content, previous_units)

    def _stream_edit_payload(
        self,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
        delta: Optional[Tuple[int, int]] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "role": "assistant",
            "msg_id": message_id,
            "edit": True,
            "rev": self._stream_rev.get(message_id, 0) + 1,
        }
        if finalize:
            payload["content"] = content
        else:
            prefix, keep = delta if delta is not None else self._stream_edit_delta(message_id, content)
            payload["keep"] = keep
            payload["append"] = content[prefix:]
        for key, values in (
            ("reply_to", self._stream_reply_to),
            ("session_id", self._stream_session_id),
        ):
            if message_id in values:
                payload[key] = values[message_id]
        return payload

    def _record_stream_edit(
        self,
        message_id: str,
        content: str,
        rev: int,
        *,
        delta: Optional[Tuple[int, int]] = None,
    ) -> None:
        self._init_stream_edits()
        prefix, keep = delta if delta is not None else self._stream_edit_delta(message_id, content)
        units = keep + _stream_utf16_len(content[prefix:])
        self._stream_text[message_id] = content
        self._stream_rev[message_id] = rev
        self._stream_last_live[message_id] = time.monotonic()
        self._stream_utf16_units[message_id] = units

    async def _flush_stream_edit(self, message_id: str) -> None:
        try:
            delay = self._stream_last_live[message_id] + _LIVE_EDIT_INTERVAL_S - time.monotonic()
            await asyncio.sleep(max(0, delay))
            # Finalize may cancel sleeping flushes, but must not interrupt socket I/O.
            self._stream_flush.pop(message_id, None)
            content = self._stream_stash.pop(message_id, None)
            if message_id not in self._stream_pending:
                return
            if content is None:
                return
            delta = self._stream_edit_delta(message_id, content)
            payload = self._stream_edit_payload(message_id, content, delta=delta)
            self._record_stream_edit(message_id, content, payload["rev"], delta=delta)
            result = await self._deliver(message_id, payload, category="turn_complete", durable=False)
            if message_id not in self._stream_pending:
                return
            if not result.success:
                # Only the consumer has the current full text for a durable fallback.
                self._stream_immediate[message_id] = True
        except asyncio.CancelledError:
            pass
        except Exception:
            self._stream_immediate[message_id] = True
            logger.warning("[hermes_bridge] trailing stream edit failed", exc_info=True)
        finally:
            if self._stream_flush.get(message_id) is asyncio.current_task():
                self._stream_flush.pop(message_id, None)

    async def _rpc_stream_snapshot(self, p: Dict[str, Any]) -> Dict[str, Any]:
        self._init_stream_edits()
        message_id = p.get("msg_id")
        if message_id not in self._stream_pending:
            return {"done": True}
        return {
            "text": self._stream_text.get(message_id, ""),
            "rev": self._stream_rev.get(message_id, 0),
        }

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {
            "id": chat_id,
            "platform": "hermes_bridge",
            "profile_id": self._profile_id,
        }

    # ------------------------------------------------------------------
    # Outbound attachments (PRD_Features.md §2.3)
    #
    # image_path/file_path have already been validated + resolved by Hermes
    # core (BasePlatformAdapter.filter_media_delivery_paths /
    # filter_local_delivery_paths run in gateway/run.py before send_image_file
    # / send_document are ever called) — safe to read directly here.
    #
    # send_voice is implemented below (#38). send_video is NOT overridden —
    # no issue currently scopes video attachments; falls back to
    # BasePlatformAdapter's default "couldn't deliver" text notice.
    #
    # send_multiple_images needs no override: BasePlatformAdapter's default
    # implementation already routes `file://` URIs through send_image_file
    # per-item (gateway/platforms/base.py), so overriding send_image_file
    # alone covers both the single-file and batched-images delivery paths.
    # ------------------------------------------------------------------

    async def _send_attachment(
        self,
        chat_id: str,
        local_path: str,
        mime: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        name: Optional[str] = None,
    ) -> SendResult:
        """Shared outbound path: read the local file, seal it as a blob,
        upload to the relay's sealed-blob store, then send a normal chat
        frame carrying the attachment ref via send() — reusing its existing
        msg_id/durable-enqueue/frame-building logic rather than duplicating
        it (this is send() with an attachment, not a separate wire concept).
        """
        # Mirrors BasePlatformAdapter's own send_image_file/send_document
        # default fallback shape: caption PREPENDED to the notice, never
        # replacing it — an upload failure must still read as a failure.
        notice = "⚠️ Couldn't deliver the attachment."
        fallback_text = f"{caption}\n{notice}" if caption else notice
        try:
            plaintext = await asyncio.to_thread(self._read_attachment_bytes, local_path)
        except OSError as exc:
            logger.warning("[hermes_bridge] attachment read failed for %s: %s", local_path, exc)
            return await self.send(chat_id=chat_id, content=fallback_text, reply_to=reply_to, metadata=metadata)

        sealed = await asyncio.to_thread(
            seal_blob, self._profile_id, plaintext, self._psk
        )
        try:
            blob_id = await self._upload_blob(sealed, mime)
        except Exception as exc:
            logger.warning("[hermes_bridge] blob upload failed: %s", exc)
            return await self.send(chat_id=chat_id, content=fallback_text, reply_to=reply_to, metadata=metadata)

        attachment: Dict[str, Any] = {"mime": mime, "blob_id": blob_id}
        if name:
            attachment["name"] = name
        return await self.send(
            chat_id=chat_id,
            content=caption or "",
            reply_to=reply_to,
            metadata=metadata,
            attachments=[attachment],
        )

    @staticmethod
    def _read_attachment_bytes(local_path: str) -> bytes:
        with open(local_path, "rb") as f:
            return f.read()

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        mime = mimetypes.guess_type(image_path)[0] or "application/octet-stream"
        return await self._send_attachment(
            chat_id,
            image_path,
            mime,
            caption=caption,
            reply_to=reply_to,
            metadata=metadata,
            name=os.path.basename(image_path),
        )

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        mime = mimetypes.guess_type(file_path)[0] or "application/octet-stream"
        return await self._send_attachment(
            chat_id,
            file_path,
            mime,
            caption=caption,
            reply_to=reply_to,
            metadata=metadata,
            name=file_name or os.path.basename(file_path),
        )

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        """Outbound voice/TTS replies (#38) — same blob path as images/documents.

        Called both for explicit send_voice() invocations and, via
        BasePlatformAdapter.play_tts's default (send_voice fallback), for
        Hermes's auto-TTS voice replies (gateway/run.py _send_voice_reply,
        gated by the /voice on|off|tts mode — already built into Hermes
        core's central slash-command dispatch, no adapter-side toggle logic
        needed here).

        Fallback to "audio/mpeg" (not "application/octet-stream" like
        send_document) if the extension is unrecognized — send_voice is only
        ever called with audio, and Hermes core's inbound STT/message-type
        classification keys off the mime starting with "audio/".
        """
        mime = mimetypes.guess_type(audio_path)[0] or "audio/mpeg"
        return await self._send_attachment(
            chat_id,
            audio_path,
            mime,
            caption=caption,
            reply_to=reply_to,
            metadata=metadata,
            name=os.path.basename(audio_path),
        )

    # ------------------------------------------------------------------
    # Streaming TTS — PCM segments as sealed tts_chunk / tts_end frames.
    # Only when the phone advertised streaming_tts via client.capabilities;
    # otherwise core falls back to whole-file send_voice unchanged.
    # ------------------------------------------------------------------

    def supports_streaming_tts(self, chat_id: str, audio_format: AudioFormat) -> bool:
        return bool(getattr(self, "_client_streaming_tts", False))

    async def begin_streaming_tts(
        self,
        chat_id: str,
        audio_format: AudioFormat,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Optional[StreamingTTSHandle]:
        if not self.supports_streaming_tts(chat_id, audio_format):
            return None
        stream_id = new_stream_id()
        session_id: Optional[str] = None
        if metadata:
            thread_id = metadata.get("thread_id")
            session_id = self._outbound_phone_session_id(thread_id)
        state = StreamingTtsState(
            stream_id=stream_id,
            chat_id=str(chat_id),
            sample_rate=int(audio_format.sample_rate),
            channels=int(audio_format.channels),
            sample_width=int(audio_format.sample_width),
            session_id=session_id,
        )
        handle = StreamingTTSHandle(chat_id=str(chat_id), audio_format=audio_format)
        # Opaque id so write/finish/abort find the same lockable state.
        handle.stream_id = stream_id  # type: ignore[attr-defined]
        self._tts_streams[stream_id] = state
        return handle

    def _tts_state(self, handle: StreamingTTSHandle) -> Optional[StreamingTtsState]:
        stream_id = getattr(handle, "stream_id", None)
        if not isinstance(stream_id, str) or not stream_id:
            return None
        return self._tts_streams.get(stream_id)

    async def _send_live_payload(self, payload: Dict[str, Any]) -> None:
        """Seal + push a non-durable frame (tts/stt). Drop silently if offline."""
        if self._ws is None:
            return
        try:
            frame = seal(self._profile_id, "out", payload, self._psk)
            await self._ws.send(frame)
        except ConnectionClosed:
            return
        except Exception as exc:
            logger.warning("[hermes_bridge] live frame send failed: %s", exc)

    async def _emit_tts_segment(self, state: StreamingTtsState, pcm: bytes, handle: StreamingTTSHandle) -> None:
        if not pcm or state.aborted:
            return
        seq = state.next_seq
        state.next_seq += 1
        payload: Dict[str, Any] = {
            "role": "tts_chunk",
            "content": "",
            "stream_id": state.stream_id,
            "seq": seq,
            "wav_b64": wav_b64_for_pcm(state, pcm),
        }
        if state.session_id:
            payload["session_id"] = state.session_id
        await self._send_live_payload(payload)
        handle.audible = True

    async def write_streaming_tts(self, handle: StreamingTTSHandle, chunk: bytes) -> None:
        state = self._tts_state(handle)
        if state is None or handle.aborted or state.aborted or state.finished:
            return
        async with state.lock:
            if state.aborted or state.finished or handle.aborted:
                return
            state.buffer.extend(chunk)
            for pcm in state.take_full_segments():
                await self._emit_tts_segment(state, pcm, handle)

    async def finish_streaming_tts(
        self, handle: StreamingTTSHandle, *, interrupted: bool = False
    ) -> None:
        state = self._tts_state(handle)
        if state is None:
            return
        async with state.lock:
            if state.finished or state.aborted:
                return
            state.finished = True
            remainder = state.take_remainder()
            if remainder:
                await self._emit_tts_segment(state, remainder, handle)
            end_payload: Dict[str, Any] = {
                "role": "tts_end",
                "content": "",
                "stream_id": state.stream_id,
                "interrupted": bool(interrupted),
            }
            if state.session_id:
                end_payload["session_id"] = state.session_id
            await self._send_live_payload(end_payload)
        self._tts_streams.pop(state.stream_id, None)

    async def abort_streaming_tts(
        self, handle: StreamingTTSHandle, error: Optional[str] = None
    ) -> None:
        state = self._tts_state(handle)
        if state is None:
            handle.aborted = True
            return
        async with state.lock:
            if state.aborted:
                return
            state.aborted = True
            handle.aborted = True
            state.buffer.clear()
            end_payload: Dict[str, Any] = {
                "role": "tts_end",
                "content": "",
                "stream_id": state.stream_id,
                "interrupted": True,
            }
            if error:
                end_payload["error"] = str(error)
            if state.session_id:
                end_payload["session_id"] = state.session_id
            await self._send_live_payload(end_payload)
        self._tts_streams.pop(state.stream_id, None)

    # ------------------------------------------------------------------
    # Interactive controls (#42 / #146) — tool-approval / slash-confirm /
    # clarify / choice-picker as native buttons via the relay `prompt` op.
    # Exec approval rides the v0.23 template method: base `send_exec_approval`
    # builds ExecApprovalPrompt; we override `_send_exec_approval_prompt` so
    # `supports_exec_approval_buttons()` is True and the turn runner skips its
    # plain-text `/approve` fallback. Returning success=False when `prompt` is
    # unsupported still lets that host fallback run. Slash-confirm / clarify
    # keep their own unsupported contracts — see each method.
    # ------------------------------------------------------------------

    # Phone button copy is fixed for clients; host `prompt.actions` only picks
    # which choices appear (gateway/platforms/base.py `_exec_approval_actions`).
    _APPROVAL_OPTION_BY_CHOICE: Dict[str, Dict[str, str]] = {
        "once": {"id": "once", "label": "Allow Once"},
        "session": {"id": "session", "label": "Session"},
        "always": {"id": "always", "label": "Always"},
        "deny": {"id": "deny", "label": "Deny", "style": "destructive"},
    }

    def _mint_prompt(self, kind: str, **extra: Any) -> str:
        """Register a pending prompt and return its id. `extra` carries
        whatever Hermes-core-side identifiers `_consume_prompt_response`
        needs to resolve it (session_key, confirm_id, clarify_id, ...)."""
        self._prune_expired_prompts()
        prompt_id = str(uuid.uuid4())
        self._pending_prompts[prompt_id] = _PendingPrompt(
            kind=kind,
            fields=extra,
            deadline=time.monotonic() + _PROMPT_TIMEOUT_S,
        )
        return prompt_id

    def _prune_expired_prompts(self) -> None:
        prompts = getattr(self, "_pending_prompts", None)
        if not prompts:
            return
        now = time.monotonic()
        expired = [prompt_id for prompt_id, entry in prompts.items() if entry.deadline <= now]
        for prompt_id in expired:
            prompts.pop(prompt_id, None)

    async def _send_prompt(
        self,
        chat_id: str,
        prompt_kind: str,
        content: str,
        options: List[Dict[str, str]],
        prompt_id: str,
        metadata: Optional[Dict[str, Any]] = None,
        *,
        multi_select: bool = False,
    ) -> SendResult:
        """Build+send a `prompt` frame — shared by all three overrides below.

        `content` MUST already carry full human-readable fallback
        instructions (e.g. "Reply /approve or /deny") — deploy-order
        defense-in-depth: the relay could advertise `prompt` in
        `supported_ops` before every paired phone runs prompt-aware code, so
        an old client degrades to a readable text bubble instead of an
        unparseable blob, with no new handshake machinery needed.
        """
        msg_id = str(uuid.uuid4())
        payload: Dict[str, Any] = {
            "role": "prompt",
            "content": content,
            "msg_id": msg_id,
            "prompt_id": prompt_id,
            "prompt_kind": prompt_kind,
            "options": options,
            # Absolute epoch ms — see _PROMPT_TIMEOUT_S doc comment.
            "expires_at": int((time.time() + _PROMPT_TIMEOUT_S) * 1000),
        }
        # Omit the flag when false so old phones see today's wire shape.
        if multi_select:
            payload["multi_select"] = True
        thread_id = metadata.get("thread_id") if metadata else None
        outbound_session_id = self._outbound_phone_session_id(thread_id)
        if outbound_session_id:
            payload["session_id"] = outbound_session_id
        # Durable (#41) — a prompt is a real message worth surviving an offline
        # phone, same contract as send()'s non-streamed path. `expires_at` is
        # absolute, so one that outlives its window while queued correctly
        # renders as expired on arrival rather than looking fresh.
        return await self._deliver(msg_id, payload)

    async def _send_exec_approval_prompt(self, prompt: Any) -> SendResult:
        """Render a v0.23 ExecApprovalPrompt as a phone `prompt` frame (#146).

        Duck-typed on ``prompt`` (chat_id/session_key/actions/command/
        description/metadata/request_id) so we do not import the host
        dataclass. A failed send (``prompt`` op missing) returns
        ``prompt_unsupported`` so the gateway's text ``/approve`` path runs.
        """
        if not self._supports("prompt"):
            return SendResult(success=False, error="prompt_unsupported")
        options: List[Dict[str, str]] = []
        for _label, choice, _style in prompt.actions:
            option = self._APPROVAL_OPTION_BY_CHOICE.get(choice)
            if option is not None:
                options.append(dict(option))
        description = prompt.description or "dangerous command"
        command = prompt.command or ""
        fallback = (
            f"⚠️ Approval required: {description}\n\n{command}\n\n"
            "Reply /approve, /approve session, /approve always, or /deny."
        )
        prompt_id = self._mint_prompt(
            "approval",
            session_key=prompt.session_key,
            request_id=prompt.request_id,
        )
        return await self._send_prompt(
            prompt.chat_id, "approval", fallback, options, prompt_id, prompt.metadata
        )

    async def send_slash_confirm(
        self,
        chat_id: str,
        title: str,
        message: str,
        session_key: str,
        confirm_id: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Slash-command confirmation prompt as native buttons (#42).

        The base-class default (gateway/platforms/base.py) just returns
        `SendResult(success=False, ...)` — its own caller
        (`_request_slash_confirm` in run.py) already treats a failed/absent
        button send as "fell back to text" and sends `message` itself as
        the reply. Mirroring that same success=False contract here when
        unsupported is correct; calling `super()` would return the exact
        same failure anyway.
        """
        if not self._supports("prompt"):
            return SendResult(success=False, error="prompt_unsupported")
        options = [
            {"id": "once", "label": "Approve Once"},
            {"id": "always", "label": "Always Approve"},
            {"id": "cancel", "label": "Cancel", "style": "cancel"},
        ]
        fallback = f"{title}\n\n{message}"
        # chat_id is stashed here (unlike approval/clarify) because
        # slash_confirm.resolve() itself runs the confirm handler and
        # RETURNS its result string for us to deliver as a follow-up
        # message — see _consume_prompt_response's slash_confirm branch.
        prompt_id = self._mint_prompt(
            "slash_confirm", session_key=session_key, confirm_id=confirm_id, chat_id=chat_id
        )
        return await self._send_prompt(chat_id, "choice", fallback, options, prompt_id, metadata)

    async def send_clarify(
        self,
        chat_id: str,
        question: str,
        choices: Optional[list],
        clarify_id: str,
        session_key: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Clarify prompt as native buttons (#42).

        Unlike send_slash_confirm, this hook's caller (the agent's
        clarify_callback in run.py) treats a failed/unsuccessful send as
        UNDELIVERABLE — there is no automatic text fallback at that call
        site; it clears the pending clarify and returns a bracketed
        sentinel string to the AGENT, never shown to the user at all. So
        when `prompt` is unsupported, OR there are no choices (open-ended
        clarify — no buttons make sense; the base class's numbered-text-
        list + mark_awaiting_text IS the correct real UX here, not merely a
        degrade path), delegate to `super()` rather than failing outright.
        """
        if not self._supports("prompt") or not choices:
            return await super().send_clarify(
                chat_id, question, choices, clarify_id, session_key, metadata=metadata
            )
        # Host tools.clarify_gateway.get_pending — multi_select arrived in
        # v0.23; older hosts (or a missing entry) keep single-select UX.
        multi_select = False
        try:
            from tools.clarify_gateway import get_pending

            pending = get_pending(clarify_id)
            if pending is not None:
                multi_select = bool(getattr(pending, "multi_select", False))
        except (ImportError, AttributeError):
            multi_select = False
        options = [{"id": str(i), "label": str(c)} for i, c in enumerate(choices)]
        options.append({"id": "__other__", "label": "Other (type answer)"})
        lines = [f"❓ {question}", ""]
        for i, c in enumerate(choices):
            lines.append(f"  {i + 1}. {c}")
        lines.append("")
        lines.append("Reply with a number, or the exact choice text.")
        if multi_select:
            lines.append(_CLARIFY_HINT_MULTI)
        fallback = "\n".join(lines)
        # options stay on the registry so option_ids resolve to labels in
        # declared order even when the phone omits content.
        prompt_id = self._mint_prompt(
            "clarify",
            clarify_id=clarify_id,
            multi_select=multi_select,
            options=options,
        )
        return await self._send_prompt(
            chat_id,
            "clarify",
            fallback,
            options,
            prompt_id,
            metadata,
            multi_select=multi_select,
        )

    async def send_choice_picker(
        self,
        chat_id: str,
        title: str,
        choices: List[Dict[str, Any]],
        session_key: str,
        on_choice_selected: Callable[[str, str], Awaitable[str]],
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Model choice prompt as native buttons, with a text fallback body."""
        if not self._supports("prompt"):
            return SendResult(success=False, error="prompt_unsupported")
        if not choices:
            return SendResult(success=False, error="no_choices")
        options = [
            {
                "id": str(i),
                "label": ("✓ " if choice.get("is_current") else "")
                + str(choice.get("label") or choice.get("value") or ""),
            }
            for i, choice in enumerate(choices)
        ]
        lines = [title, ""]
        lines.extend(f"  {i + 1}. {option['label']}" for i, option in enumerate(options))
        content = "\n".join(lines)
        prompt_id = self._mint_prompt(
            "choice_picker",
            choices=choices,
            on_choice_selected=on_choice_selected,
            chat_id=chat_id,
        )
        return await self._send_prompt(chat_id, "choice", content, options, prompt_id, metadata)

    def _pop_prompt(self, prompt_id: str) -> Optional[Dict[str, Any]]:
        entry = self._pending_prompts.pop(prompt_id, None)
        if entry is None:
            return None
        if entry.deadline <= time.monotonic():
            return None
        return {"kind": entry.kind, **entry.fields}

    async def _consume_prompt_response(self, payload: Dict[str, Any]) -> None:
        """Resolve a pending prompt (#42) from its `prompt_response` frame.

        Pops the registry entry BEFORE calling the resolve function —
        replay safety: a `prompt_response` frame carries a `seq` (durably
        queued phone->gateway like any other inbound frame, #41's
        allow_stale grace window applies to it too), so a duplicate/
        replayed response must not re-resolve an already-answered prompt.
        Popping first makes a second delivery a guaranteed no-op regardless
        of what the resolve call itself does.
        """
        prompt_id = str(payload.get("prompt_id", ""))
        option_id = str(payload.get("option_id", ""))
        raw_option_ids = payload.get("option_ids")
        option_ids: Optional[List[str]] = None
        if isinstance(raw_option_ids, list):
            option_ids = [str(item) for item in raw_option_ids if str(item)]
        # Multi-select submit may omit a single option_id and send option_ids.
        if not prompt_id or (not option_id and not option_ids):
            return
        entry = self._pop_prompt(prompt_id)
        if entry is None:
            logger.info(
                "[hermes_bridge] prompt_response for unknown/already-resolved prompt_id=%s",
                prompt_id[:8],
            )
            return
        kind = entry.get("kind")
        try:
            if kind == "approval":
                # Card resolver ties the press to this prompt's request_id
                # (tools.approval.resolve_gateway_approval_card); older hosts
                # only have the FIFO resolve_gateway_approval.
                if not option_id:
                    return
                try:
                    from tools.approval import resolve_gateway_approval_card
                except (ImportError, AttributeError):
                    from tools.approval import resolve_gateway_approval

                    resolve_gateway_approval(entry["session_key"], option_id)
                else:
                    resolve_gateway_approval_card(
                        entry["session_key"], option_id, entry.get("request_id")
                    )
            elif kind == "slash_confirm":
                if not option_id:
                    return
                try:
                    from tools.slash_confirm import resolve as resolve_slash_confirm
                except (ImportError, AttributeError) as exc:
                    _warn_private_import_once("tools.slash_confirm.resolve", exc)
                    return

                # Unlike resolve_gateway_approval/resolve_gateway_clarify
                # (both unblock an already-running waiter; the ongoing turn
                # sends its own follow-up), slash_confirm.resolve() is
                # `async def` and directly AWAITS + RUNS the registered
                # confirm handler itself, returning its result string — that
                # string must be actively delivered as a follow-up message
                # here, or the confirmed action's outcome is silently lost
                # (verified against telegram/adapter.py's own `sc:` callback
                # handler, which does the same send-after-resolve).
                result_text = await resolve_slash_confirm(
                    entry["session_key"], entry["confirm_id"], option_id
                )
                if result_text:
                    await self.send(chat_id=entry["chat_id"], content=result_text)
            elif kind == "clarify":
                from tools.clarify_gateway import mark_awaiting_text, resolve_gateway_clarify

                selected_ids = option_ids if option_ids else ([option_id] if option_id else [])
                if "__other__" in selected_ids:
                    mark_awaiting_text(entry["clarify_id"])
                elif entry.get("multi_select") and option_ids:
                    # Join labels in the prompt's option order (not tap order).
                    selected = set(option_ids)
                    labels = [
                        str(opt.get("label", ""))
                        for opt in entry.get("options") or []
                        if str(opt.get("id", "")) in selected
                        and str(opt.get("id", "")) != "__other__"
                    ]
                    resolve_gateway_clarify(entry["clarify_id"], ", ".join(labels))
                else:
                    # Single-select (or old app tapping one id on a multi
                    # prompt): content is the chosen label from the phone.
                    resolve_gateway_clarify(entry["clarify_id"], str(payload.get("content", "")))
            elif kind == "choice_picker":
                try:
                    choice_index = int(option_id)
                except ValueError:
                    logger.info("[hermes_bridge] invalid choice-picker option_id=%s", option_id)
                    return
                choices = entry["choices"]
                if choice_index < 0 or choice_index >= len(choices):
                    logger.info("[hermes_bridge] choice-picker option_id out of range=%s", option_id)
                    return
                try:
                    result_text = await entry["on_choice_selected"](
                        entry["chat_id"], str(choices[choice_index].get("value") or "")
                    )
                except Exception as exc:
                    await self.send(
                        chat_id=entry["chat_id"], content=f"Couldn't apply that choice: {exc}"
                    )
                    return
                if isinstance(result_text, str) and result_text:
                    await self.send(chat_id=entry["chat_id"], content=result_text)
            else:
                logger.warning("[hermes_bridge] unknown pending-prompt kind=%s", kind)
        except Exception as exc:
            if isinstance(exc, (ImportError, AttributeError)):
                module = {
                    "approval": "tools.approval.resolve_gateway_approval",
                    "clarify": "tools.clarify_gateway",
                }.get(kind)
                if module:
                    _warn_private_import_once(module, exc)
                    return
            logger.warning("[hermes_bridge] prompt resolution failed (kind=%s): %s", kind, exc)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _receive_loop(self) -> None:
        """Read frames from the relay and hand chat work to the dispatch worker.

        Reader only — it must never await agent work. ``handle_message`` can
        run for minutes, and every ``rpc.request`` arrives on this same
        socket, so an inline await here starves every RPC the phone makes
        during a turn (RPC_REPLY_TIMEOUT_MS in app/api/relay/message+api.ts is
        12s, well under a normal turn). Chat frames go on a queue consumed
        serially by ``_dispatch_worker``, which is also the only writer of the
        durable cursor.

        Reconnect is still gated on the in-flight turn finishing (the worker is
        awaited below before this returns to the supervisor). That is unchanged
        from the single-loop version, where the ``async for`` was equally
        blocked by ``handle_message`` — the split buys RPC liveness, not faster
        reconnects.
        """
        queue: "asyncio.Queue" = asyncio.Queue()
        worker = asyncio.ensure_future(self._dispatch_worker(queue))
        try:
            async for raw in self._ws:
                try:
                    self._read_frame(raw, queue)
                except Exception as exc:
                    logger.warning("[hermes_bridge] inbound frame read error: %s", exc)
        except ConnectionClosed:
            logger.info("[hermes_bridge] relay connection closed")
        except Exception as exc:
            logger.error("[hermes_bridge] receive loop error: %s", exc)
        finally:
            # The sentinel goes on the TAIL of a FIFO queue, so the worker
            # drains everything already read before it stops. That is
            # load-bearing, not incidental: _read_frame decrypts before
            # queueing, so a queued frame's nonce is already in crypto.py's
            # module-level _nonce_cache. Dropping the backlog here would leave
            # the cursor behind it, the relay would replay those rows on
            # reconnect, and open_frame would reject every one as a nonce
            # replay — dedup is mandatory even under allow_stale — losing them
            # permanently and silently. Before the reader/worker split the
            # exposure was one frame; the reader running ahead makes it N.
            #
            # Only disconnect() cancels mid-drain, and that is safe: the
            # process is going away, and a restart gets a fresh nonce cache, so
            # the replay decrypts.
            queue.put_nowait(None)
            try:
                await worker
            finally:
                if not worker.done():
                    worker.cancel()
        # Return to the supervisor (_run_loop), which reconnects with backoff.

    def _replay_window_open(self) -> bool:
        """Whether a deliberately-stale (backlog) frame is currently expected.

        Closed by the relay's explicit `backlog_done` marker, which server/ws.ts
        sends once the backlog AND any live frames buffered behind it have been
        flushed — that scopes allow_stale to a genuine replay rather than to a
        guessed interval. The time check is only the fallback ceiling for a
        relay too old to send the marker; see _INBOUND_REPLAY_GRACE_S.
        """
        if not self._backlog_open:
            return False
        if (time.time() - self._ws_connected_at) >= _INBOUND_REPLAY_GRACE_S:
            self._backlog_open = False
            return False
        return True

    def _read_frame(self, raw, queue: "asyncio.Queue") -> None:
        """Classify one inbound wire frame.

        Synchronous and non-blocking by design (see ``_receive_loop``):
        control frames are handled here, ``rpc.request`` is detached, and
        everything else is queued for serial dispatch.
        """
        text = raw if isinstance(raw, str) else raw.decode()
        # The relay forwards JSON.stringify({role, content}) where content
        # is the sealed base64 frame.  Fall back to treating the raw text
        # as the bare frame for forward-compat.
        try:
            parsed_msg = json.loads(text)
        except (json.JSONDecodeError, TypeError):
            parsed_msg = None
        if not isinstance(parsed_msg, dict):
            parsed_msg = None

        if parsed_msg is not None and parsed_msg.get("type") == "hello":
            # Capability handshake (#40) — plaintext control frame, never
            # passed to open_frame/decrypt. One per connection; see
            # capability.py for the wire contract.
            try:
                self._descriptor = CapabilityDescriptor.from_json(text)
                logger.info(
                    "[hermes_bridge] relay capability handshake: supported_ops=%s",
                    self._descriptor.supported_ops or "(legacy)",
                )
            except Exception as exc:
                logger.warning("[hermes_bridge] malformed hello frame: %s", exc)
            return

        if parsed_msg is not None and parsed_msg.get("type") == "backlog_done":
            # End-of-backlog marker (#41) — plaintext control frame. Closes the
            # allow_stale window immediately instead of leaving it open for the
            # whole fallback interval. See _replay_window_open.
            self._backlog_open = False
            return

        # Durable-queue replay (#41): a `seq` present means this frame came
        # from the phone->gateway backlog (server/ws.ts replays
        # inbound_messages on reconnect) or the live subscribe path right
        # after it. Dedup on seq is safe to apply regardless (it only ever
        # narrows dispatch). Absent `seq` (rpc.request frames, or a relay
        # predating #41) always dispatches — fail-open, same rule as #40's
        # op discovery.
        seq = parsed_msg.get("seq") if parsed_msg is not None else None
        if seq is not None:
            if seq <= self._inbound_seen_seq:
                logger.info("[hermes_bridge] skipping already-seen inbound seq=%s", seq)
                return
            # Gap detection (#41): inbound_messages is count-capped in the
            # insert transaction (no floor-tracking, unlike the gateway->phone
            # table — see server/push.ts pruneInboundMessages) — there is no
            # chat UI here to render a notice in, so a discontinuity in seq is
            # surfaced as a log warning only, per this issue's AC.
            #
            # Reference is the previous seq READ on this connection, falling
            # back to the durable cursor for the first one (`_inbound_seen_seq`
            # resets every reconnect). It cannot be `_inbound_cursor` alone:
            # the reader now runs ahead of the worker, so a perfectly
            # contiguous 5,6,7 would compare 6 and 7 against a cursor still
            # sitting at 4 and warn about a gap that does not exist.
            #
            # Guard on reference > 0 — a fresh adapter (nothing dispatched
            # yet) seeing its first message at seq > 1 is not a gap, just a
            # phone that sent messages before this gateway ever connected
            # (mirrors lib/relay-queue.ts computeGap's `since > 0` guard).
            reference = self._inbound_seen_seq or self._inbound_cursor
            expected_next = reference + 1
            if reference > 0 and seq > expected_next:
                logger.warning(
                    "[hermes_bridge] inbound seq gap: expected %s, got %s — "
                    "%d message(s) may have been pruned before delivery",
                    expected_next,
                    seq,
                    seq - expected_next,
                )
            self._inbound_seen_seq = seq

        # allow_stale bypasses the 60s freshness check — deliberately NOT
        # gated on `seq` alone, since that field is relay-supplied and
        # unauthenticated (see _INBOUND_REPLAY_GRACE_S: trusting it
        # unconditionally would let a malicious relay replay old captured
        # frames indefinitely).
        frame = parsed_msg.get("content", text) if parsed_msg is not None else text
        payload = open_frame(
            self._profile_id,
            "in",
            frame,
            self._psk,
            allow_stale=(seq is not None and self._replay_window_open()),
        )
        if payload is None:
            logger.warning("[hermes_bridge] dropped frame: decrypt/replay/timestamp check failed")
            return

        if payload.get("role") == "rpc.request":
            # Never durably queued (message+api.ts excludes it), so it carries
            # no seq and takes no part in the cursor. Detached so a long turn
            # already running in the worker can't delay the reply past the
            # relay's 12s RPC timeout.
            rpc = payload.get("rpc") or {}
            logger.info(
                "[hermes_bridge] rpc dispatch method=%s id=%s",
                rpc.get("method"),
                str(rpc.get("id", ""))[:8],
            )
            asyncio.ensure_future(self._handle_rpc(payload))
            return

        queue.put_nowait((seq, payload))

    async def _dispatch_worker(self, queue: "asyncio.Queue") -> None:
        """Serially dispatch queued inbound frames and own the durable cursor.

        The cursor advances only in queue order and never past a failure: a
        raising dispatch drops the connection so the supervisor's reconnect
        replays from the last seq that actually succeeded. Advancing a plain
        high-water mark here instead — as this code did before — skipped the
        failed seq permanently the moment any later one succeeded, and the gap
        check in ``_read_frame``, keyed off that same cursor, could not see it.
        """
        while True:
            item = await queue.get()
            if item is None:
                return
            seq, payload = item
            try:
                if payload.get("role") == "prompt_response":
                    # Detached deliberately (#42): a turn blocked awaiting this
                    # approval would deadlock behind its own answer if it were
                    # resolved inline. Firing the task is instant, so the
                    # cursor below still advances strictly in order.
                    asyncio.ensure_future(self._consume_prompt_response(payload))
                else:
                    event = await self._build_event(payload)
                    if event is not None:
                        await self.handle_message(event)
            except Exception as exc:
                logger.error(
                    "[hermes_bridge] dispatch failed at seq=%s: %s — dropping the "
                    "connection to replay from cursor %s",
                    seq,
                    exc,
                    self._inbound_cursor,
                )
                # _run_loop may already have cleared _ws while this task drained.
                ws = self._ws
                if ws is not None:
                    try:
                        await ws.close()
                    except Exception:
                        pass
                return
            if seq is not None:
                self._inbound_cursor = seq
                _write_inbound_cursor(self._profile_id, seq)

    async def _build_event(self, payload: Dict[str, Any]) -> Optional[MessageEvent]:
        """Turn a decrypted inbound payload into a MessageEvent, fetching any
        sealed attachments into the local media cache first."""
        media_urls: List[str] = []
        media_types: List[str] = []
        attachments = payload.get("attachments") or []
        message_type = MessageType.TEXT
        msg_id = payload.get("msg_id")
        phone_session_id = hermes_session_to_continue(payload)
        requested_core_profile = payload.get("core_profile")
        source_profile = None
        if isinstance(requested_core_profile, str) and requested_core_profile.strip():
            try:
                source_profile = await self._resolve_core_profile(requested_core_profile.strip())
            except _RpcError as exc:
                code = str(exc)
                logger.warning("[hermes_bridge] rejected core profile: %s", code)
                await self._deliver(
                    str(uuid.uuid4()),
                    {
                        "role": "error",
                        "content": "This profile isn't available on the Laptop.",
                        "error_code": code,
                        "session_id": phone_session_id,
                    },
                )
                return None
        try:
            thread_id = await self._bridge_thread_id(payload, source_profile, profile_resolved=True)
        except _RpcError as exc:
            code = str(exc)
            frame: Dict[str, Any] = {
                "role": "error",
                "content": "Couldn't continue this session",
                "session_id": phone_session_id,
            }
            if code == "local_owned":
                await self._forward_local_owned(payload, source_profile)
                return None
            await self._deliver(str(uuid.uuid4()), frame)
            return None
        if attachments:
            media_urls, media_types = await self._download_attachments_to_media(attachments)
            if any(mt.startswith("audio/") for mt in media_types):
                message_type = MessageType.VOICE
            elif any(mt.startswith("image/") for mt in media_types):
                message_type = MessageType.PHOTO
            elif any(mt.startswith("video/") for mt in media_types):
                message_type = MessageType.VIDEO
            elif media_types:
                message_type = MessageType.DOCUMENT
        if not requested_core_profile and thread_id:
            source_profile = getattr(self, "_thread_core_profile", {}).get(thread_id)
        if not thread_id:
            self._remember_bare_key_phone_session(bare_key_phone_session_from_payload(payload))
        if thread_id and phone_session_id:
            _remember_bounded(
                self._thread_phone_session, thread_id, phone_session_id, _THREAD_PHONE_SESSION_LIMIT
            )
        elif thread_id and is_continuation_thread(thread_id):
            derived = phone_session_from_continuation_thread(thread_id)
            if derived:
                _remember_bounded(
                    self._thread_phone_session, thread_id, derived, _THREAD_PHONE_SESSION_LIMIT
                )
                phone_session_id = phone_session_id or derived
        if thread_id and source_profile:
            thread_profiles = getattr(self, "_thread_core_profile", {})
            if thread_profiles.get(thread_id) != source_profile:
                thread_profiles.pop(thread_id, None)
                thread_profiles[thread_id] = source_profile
                while len(thread_profiles) > _THREAD_CORE_PROFILE_LIMIT:
                    thread_profiles.pop(next(iter(thread_profiles)))
                _save_thread_core_profiles(self._profile_id, thread_profiles)
        if isinstance(msg_id, str) and phone_session_id:
            self._message_session_id = getattr(self, "_message_session_id", {})
            _remember_bounded(
                self._message_session_id, msg_id, phone_session_id, _MESSAGE_SESSION_LIMIT
            )
        content = payload["content"]
        pending_handoffs = getattr(self, "_pending_handoffs", {})
        handoff = pending_handoffs.pop(thread_id, None) if thread_id else None
        if handoff:
            content = f"{handoff}{content}"
        source = self.build_source(chat_id=self._profile_id, user_id="mobile", thread_id=thread_id)
        if source_profile:
            source.profile = source_profile
        if is_continuation_thread(thread_id) and phone_session_id:
            bound = await self._bind_foreign_continuation(source, phone_session_id)
            if not bound:
                await self._deliver(
                    str(uuid.uuid4()),
                    {
                        "role": "error",
                        "content": "Couldn't continue this session",
                        "session_id": phone_session_id,
                    },
                )
                return None
        return MessageEvent(
            text=content,
            source=source,
            media_urls=media_urls,
            media_types=media_types,
            message_type=message_type,
            # Phone's own msg_id, carried INSIDE the sealed payload (#45,
            # lib/crypto.ts MessagePayload.msg_id) — distinct from the
            # top-level POST field of the same name, which never reaches here
            # (see [profile_id].tsx's handleSend doc comment). Lets
            # on_processing_start/on_processing_complete address a `react` ack
            # frame back at this exact message.
            message_id=msg_id,
        )

    async def _handle_rpc(self, payload: Dict[str, Any]) -> None:
        """Dispatch an RPC frame through the operation policy module."""
        dispatcher = getattr(self, "_rpc_dispatcher", None)
        if dispatcher is None:  # test harnesses may construct via __new__.
            dispatcher = OperationDispatcher(self)
            self._rpc_dispatcher = dispatcher
        await dispatcher.dispatch(payload)

    # ------------------------------------------------------------------
    # RPC handlers — invoked by OperationDispatcher through this host.
    # Contract: take a params dict, return the response data. Raise
    # _RpcError("<code>") for validation failures; let HTTPError and
    # connection errors propagate — _handle_rpc classifies them uniformly.
    # ------------------------------------------------------------------

    async def _listed_bridge_sessions(
        self,
        core_profile: Optional[str] = None,
        *,
        resolved_core_profile: Optional[str] = None,
        profile_resolved: bool = False,
    ) -> List[dict]:
        profile = resolved_core_profile if profile_resolved else await self._resolve_core_profile(core_profile)
        query = {"limit": 100}
        if profile:
            query["profile"] = profile
        data = await self._api.get(f"/api/sessions?{urlencode(query)}")
        if not isinstance(data, dict):
            return []
        rows = data.get("sessions")
        return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []

    async def _fetch_session_row(
        self,
        session_id: str,
        profile: Optional[str] = None,
    ) -> Optional[dict]:
        """GET /api/sessions/{id} for a row outside the limit=100 list.

        Uses ``get_on_working_port`` so a dashboard 404 (unknown / new phone
        chat) is authoritative: return None without clearing the proven port
        or probing api_server. Raises on other errors so callers fail closed
        instead of treating a foreign id as a thread.
        """
        query = f"?{urlencode({'profile': profile})}" if profile else ""
        data = await self._api.get_on_working_port(
            f"/api/sessions/{quote(session_id, safe='')}{query}"
        )
        return data if isinstance(data, dict) else None

    @staticmethod
    def _session_known_in_listed_rows(session_id: str, rows: List[dict]) -> bool:
        for row in rows:
            if not isinstance(row, dict):
                continue
            if row.get("id") == session_id:
                return True
            if row.get("source") == "hermes_bridge" and row.get("thread_id") == session_id:
                return True
        return False

    def _remember_bare_key_phone_session(self, session_id: Optional[str]) -> None:
        """Persist which phone chat last drove the legacy bare DM key."""
        remembered = session_id.strip() if isinstance(session_id, str) and session_id.strip() else None
        current = getattr(self, "_bare_key_phone_session", None)
        if current == remembered:
            return
        self._bare_key_phone_session = remembered
        _save_bare_key_phone_session(self._profile_id, remembered)

    def _outbound_phone_session_id(
        self,
        thread_id: Any,
        *,
        is_unsolicited: bool = False,
    ) -> Optional[str]:
        """Phone session_id to stamp on an outbound frame, or None to leave unstamped.

        Threaded replies use the thread→phone map. Bare-key (no thread) replies use the
        remembered phone session when it is a real chat id — never Agent inbox (agent:…).
        No session-store fallback: guessing the gateway row bound to the bare key risks
        filing Agent-inbox turns into a listed session.
        """
        if is_unsolicited:
            return None
        if isinstance(thread_id, str) and thread_id:
            return stamp_phone_session_id(thread_id, getattr(self, "_thread_phone_session", {}))
        return stamp_bare_key_session_id(getattr(self, "_bare_key_phone_session", None))

    async def _bridge_thread_id(
        self,
        payload: Dict[str, Any],
        resolved_core_profile: Optional[str] = None,
        *,
        profile_resolved: bool = False,
    ) -> Optional[str]:
        """Resolve the gateway thread for a phone chat."""
        session_id = hermes_session_to_continue(payload)
        if not session_id:
            return None
        # Prefix is decisive even when the session list is down: never fall
        # through to the bare key or to thread id ``cont_<local-id>``.
        if is_local_platform_id(session_id):
            raise _RpcError("local_owned")
        profile = (
            resolved_core_profile
            if profile_resolved
            else await self._resolve_core_profile(payload.get("core_profile"))
        )
        try:
            rows = await self._listed_bridge_sessions(
                payload.get("core_profile"),
                resolved_core_profile=profile,
                profile_resolved=True,
            )
        except Exception:
            return session_id
        if self._session_known_in_listed_rows(session_id, rows):
            matched = next(
                (row for row in rows if isinstance(row, dict) and row.get("id") == session_id),
                None,
            )
            if is_local_owned_session(session_id, matched):
                raise _RpcError("local_owned")
            return bridge_thread_id(session_id, rows)
        # Outside the limit=100 window: detail lookup so foreign ids get cont_.
        try:
            detail = await self._fetch_session_row(session_id, profile)
        except Exception as exc:
            logger.warning(
                "[hermes_bridge] session detail lookup failed for %s: %s",
                session_id,
                type(exc).__name__,
            )
            raise _RpcError("session_not_continuable") from exc
        if is_local_owned_session(session_id, detail):
            raise _RpcError("local_owned")
        if detail is None:
            return session_id  # new phone chat not yet listed
        return bridge_thread_id(session_id, [detail])

    async def _gateway_session_id(
        self,
        session_id: str,
        core_profile: Optional[str] = None,
        *,
        profile_resolved: bool = False,
    ) -> str:
        try:
            rows = await self._listed_bridge_sessions(
                core_profile, resolved_core_profile=core_profile, profile_resolved=profile_resolved
            )
        except Exception:
            return session_id
        return resolve_message_session_id(session_id, rows)

    def _own_core_profile_name(self) -> str:
        """Gateway process profile name; matches `_resolve_core_profile` own-name lookup."""
        try:
            from hermes_constants import get_hermes_home, profile_name_for_home

            return profile_name_for_home(get_hermes_home()) or "default"
        except Exception:
            return "default"

    def _multiplex_profiles_enabled(self) -> bool:
        """True only when this gateway process is the multiplex runner."""
        runner = getattr(self, "gateway_runner", None)
        config = getattr(runner, "config", None) if runner is not None else None
        return bool(getattr(config, "multiplex_profiles", False))

    def _recorded_served_profiles(self) -> Any:
        """Machine-global multiplex roster; valid only for the live default multiplexer."""
        from hermes_cli.gateway_multiplex_served import recorded_served_profiles

        return recorded_served_profiles()

    def _gateway_served_profiles(self) -> List[str]:
        """Profiles this gateway process serves.

        Standalone gateways must not trust ``recorded_served_profiles()`` — that
        list is written by the live default multiplexer and leaks foreign
        profiles (e.g. expo-hermes) into an isolated e2e gateway's roster.
        """
        own = self._own_core_profile_name()
        if not self._multiplex_profiles_enabled():
            return [own]
        served = self._recorded_served_profiles()
        if not isinstance(served, (list, tuple, set)):
            raise RuntimeError("served profile snapshot unavailable")
        return [str(name) for name in served]

    async def _rpc_sessions_list(self, p: Dict[str, Any]) -> Any:
        profile = await self._resolve_core_profile(p.get("core_profile"))
        query = {"limit": 100}
        if profile:
            query["profile"] = profile
        data = await self._api.get(f"/api/sessions?{urlencode(query)}")
        expected = profile if profile else self._own_core_profile_name()
        sessions = data.get("sessions") if isinstance(data, dict) else None
        if isinstance(sessions, list):
            for row in sessions:
                if not isinstance(row, dict):
                    continue
                row_profile = row.get("profile")
                if isinstance(row_profile, str) and row_profile and row_profile != expected:
                    logger.warning(
                        "[hermes_bridge] sessions.list served by profile %s, expected %s; refusing",
                        row_profile,
                        expected,
                    )
                    raise _RpcError("profile_mismatch")
        return rewrite_listed_sessions(data)

    async def _rpc_sessions_active(self, p: Dict[str, Any]) -> Any:
        return {
            "active": sorted(
                stamp_phone_session_id(t, self._thread_phone_session) for t in self._active_threads
            )
        }

    def _session_db_for_continue(self) -> Any:
        """Session DB used to resolve compression tips. Prefer the runner's handle."""
        runner = getattr(self, "gateway_runner", None)
        db = getattr(runner, "_session_db", None) if runner is not None else None
        if db is not None:
            return db
        store = getattr(self, "_session_store", None)
        if store is None:
            return None
        # PRIVATE: SessionStore keeps the SQLite handle as `_db` (see PRIVATE_IMPORTS.md).
        try:
            db = getattr(store, "_db", None)
        except Exception as exc:
            _warn_private_import_once("gateway.session.SessionStore._db", exc)
            db = None
        if db is not None:
            return db
        # v0.23.3+ leaves `_db` at its explicit pin, so a running gateway answers None here and
        # resolves the handle per call through the storage interface.
        # PRIVATE: `_scoped_persistence()` and its `lineage` reader (see PRIVATE_IMPORTS.md).
        return _lineage_session_db(store)

    def _canonicalize_for_continue(self, source: Any) -> None:
        """Pin RoutingIdentity the same way core ingress does before key derivation.

        Guarded: old cores / ``__new__`` test rigs may lack ``_canonicalize``.
        """
        canonicalize = getattr(self, "_canonicalize", None)
        if not callable(canonicalize):
            return
        try:
            canonicalize(source)
        except Exception as exc:
            logger.debug(
                "[hermes_bridge] _canonicalize before continue bind failed: %s",
                type(exc).__name__,
            )

    async def _bind_foreign_continuation(self, source: Any, listed_id: str) -> bool:
        """Point the bridge routing key at ``listed_id`` (or its compression tip).

        Returns False when a switch was required and failed — caller must drop
        the message. Returns True when already bound, switched, or the store is
        unavailable (old core / test harness: fall through without crashing).
        Laptop-app ids return False before get_or_create or switch_session.
        """
        if is_local_platform_id(listed_id):
            logger.warning("[hermes_bridge] refused to bind laptop session %s", listed_id)
            return False
        runner = getattr(self, "gateway_runner", None)
        async_store = getattr(runner, "async_session_store", None) if runner is not None else None
        store = getattr(self, "_session_store", None)
        if async_store is None and store is None:
            return True

        try:
            # Core pins identity on ingress before deriving keys; bind under the
            # same key or the turn runs in a fresh context-less session.
            self._canonicalize_for_continue(source)
            if async_store is not None:
                entry = await async_store.get_or_create_session(source)
            else:
                entry = await asyncio.to_thread(store.get_or_create_session, source)

            resolved_tip: Optional[str] = None
            lineage_ids: Optional[List[str]] = None
            db = self._session_db_for_continue()
            if db is not None:
                resolve = getattr(db, "resolve_resume_session_id", None)
                if callable(resolve):
                    try:
                        if asyncio.iscoroutinefunction(resolve):
                            tip = await resolve(listed_id)
                        else:
                            tip = await asyncio.to_thread(resolve, listed_id)
                        if isinstance(tip, str) and tip:
                            resolved_tip = tip
                    except Exception as exc:
                        logger.debug(
                            "[hermes_bridge] resolve_resume_session_id failed for %s: %s",
                            listed_id,
                            type(exc).__name__,
                        )
                lineage_fn = getattr(db, "get_compression_lineage", None)
                if callable(lineage_fn):
                    try:
                        tip_id = resolved_tip or listed_id
                        if asyncio.iscoroutinefunction(lineage_fn):
                            lineage = await lineage_fn(tip_id)
                        else:
                            lineage = await asyncio.to_thread(lineage_fn, tip_id)
                        if isinstance(lineage, list):
                            lineage_ids = [sid for sid in lineage if isinstance(sid, str)]
                    except Exception as exc:
                        logger.debug(
                            "[hermes_bridge] get_compression_lineage failed for %s: %s",
                            listed_id,
                            type(exc).__name__,
                        )

            target = continuation_switch_target(
                entry.session_id,
                listed_id,
                resolved_tip=resolved_tip,
                lineage_ids=lineage_ids,
            )
            if target is None:
                return True

            if async_store is not None:
                switched = await async_store.switch_session(
                    entry.session_key, target, preserve_prompt_pin=False
                )
            else:
                switched = await asyncio.to_thread(
                    store.switch_session,
                    entry.session_key,
                    target,
                    preserve_prompt_pin=False,
                )
            return switched is not None
        except Exception as exc:
            logger.warning(
                "[hermes_bridge] continue bind failed for %s: %s",
                listed_id,
                type(exc).__name__,
            )
            return False

    def _connect_local_owner(self, profile):
        return local_owner.connect(profile, _warn_private_import_once)

    # ── Local-session viewer holds (#135) ─────────────────────────────────────
    # v0.22.6+'s orphan reaping ends a laptop local session whose last viewer
    # left, `sessions.orphan_end_grace_s` (default 300 s) after the detach. The
    # bridge's own owner connection is per-turn, so a CLI/TUI/Desktop session a
    # phone keeps continuing had NO viewer between phone turns and was reaped
    # while the phone was still using it (device-verified on the AVD,
    # end_reason='ws_orphan_reap'). A session the bridge continues therefore
    # holds ONE long-lived owner connection (session.resume — a subscriber, the
    # same client class a terminal is) from its first continue, released when
    # the adapter stops or the relay drops (phone unreachable): that session
    # then reaps through the owner's normal policy. Phone turns that follow a
    # release re-register the hold through the per-turn path.

    def _ensure_local_viewer(self, session_id, profile):
        """Start holding *session_id* as its viewer, or return the live hold.

        A hold may end at any moment (owner stopped, adapter releasing); the
        turn path treats a dead hold like no hold. Past the cap the call degrades
        to the per-turn shape instead of leaking holds."""
        entries = getattr(self, "_local_viewer_entries", None)
        if entries is None:
            entries = self._local_viewer_entries = {}
        entry = entries.get(session_id)
        if entry is not None and not entry.task.done():
            return entry
        if len(entries) >= _LOCAL_VIEWER_LIMIT:
            logger.info("[hermes_bridge] local viewer cap reached; per-turn shape for %s", session_id)
            return None
        entry = _LocalViewerEntry(session_id)
        entry.task = asyncio.create_task(self._hold_local_viewer(session_id, profile, entry))
        entries[session_id] = entry
        return entry

    async def _hold_local_viewer(self, session_id, profile, entry):
        """One owner connection held for *session_id*: the subscriber seat.

        The event pump only keeps the client's queue drained; replies reach the
        phone through each turn's own connection as before."""
        try:
            async with self._connect_local_owner(profile) as client:
                await client.rpc("session.resume", session_id=session_id)
                entry.ready.set()
                while True:
                    if isinstance((frame := await client.events.get()), BaseException):
                        raise frame
        except asyncio.CancelledError:
            logger.info("[hermes_bridge] local viewer released for %s", session_id)
            raise
        except Exception as exc:
            logger.info("[hermes_bridge] local viewer ended for %s: %s: %s",
                        session_id, type(exc).__name__, exc)
        finally:
            if isinstance(getattr(self, "_local_viewer_entries", None), dict) \
                    and self._local_viewer_entries.get(session_id) is entry:
                del self._local_viewer_entries[session_id]

    async def _release_local_viewers(self):
        """End every viewer hold: the adapter is stopping or the phone became
        unreachable (relay drop / before reconnect). Each ws close detaches its
        session; the owner's orphan policy takes over from there (#135)."""
        entries = getattr(self, "_local_viewer_entries", None)
        if not entries:
            self._local_viewer_entries = {}
            return
        self._local_viewer_entries = {}
        tasks = [entry.task for entry in entries.values() if not entry.task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        logger.info("[hermes_bridge] local viewers released: %d hold(s)", len(tasks))

    async def _continue_local_owned(self, session_id, profile):
        try:
            async with self._connect_local_owner(profile) as client:
                attached = await client.rpc("session.resume", session_id=session_id)
                if not isinstance(attached.get("session_id"), str) or not attached["session_id"]:
                    raise ValueError("Owner returned no runtime session id")
            entry = self._ensure_local_viewer(session_id, profile)
            if entry is not None:
                # The hold counts as the session's viewer; keep continuing only
                # if that seat really landed (#135). A hold that died or never
                # attached degrades to the per-turn shape, not to a fork.
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(entry.ready.wait(), 30)
        except Exception as exc:
            logger.warning("[hermes_bridge] local owner unavailable; falling back to fork: %s: %s",
                           type(exc).__name__, exc)
            return local_owned_continue_result(session_id)
        return {"id": session_id, "continued": True, "owner": "local"}

    async def _local_owner_error(self, payload, code, message):
        await self._deliver(str(uuid.uuid4()), {
            "role": "error", "content": message, "error_code": code,
            "session_id": payload.get("session_id"), "reply_to": payload.get("msg_id"),
        })

    async def _forward_local_owned(self, payload, profile):
        if payload.get("attachments"):
            await self._local_owner_error(payload, "local_attachments_unsupported",
                "Attachments aren't supported when continuing a Local chat. Send text from the phone or attach files on the Laptop.")
            return
        msg_id = payload.get("msg_id")
        if not isinstance(msg_id, str) or not msg_id:
            await self._local_owner_error(payload, "missing_msg_id", "A message id is required to continue a Local chat.")
            return
        request_id = local_owner.submission_id(self._profile_id, payload["session_id"], msg_id)
        tasks = getattr(self, "_local_owner_tasks", None)
        if tasks is None:
            tasks = self._local_owner_tasks = {}
        previous = tasks.get(request_id)
        if previous is not None:
            if (previous.done() and not previous.cancelled()
                    and previous.exception() is None and previous.result() is False):
                del tasks[request_id]  # A definite pre-commit refusal may be retried.
            else:
                return  # Includes unconfirmed submits: never submit those again.
        # Retain uncertain outcomes for this adapter's lifetime; completed replies
        # may leave the cache because the owner's submission id is durable.
        for key, task in list(tasks.items()):
            if len(tasks) < 512:
                break
            if task.done() and not task.cancelled() and task.exception() is None and task.result() is True:
                del tasks[key]
        ready = asyncio.Event()
        tasks[request_id] = asyncio.create_task(self._run_local_owner(payload, profile, request_id, ready))
        # Admission answers promptly; do not block the inbound FIFO on the whole model turn.
        await ready.wait()

    def _local_turn_progress(self, payload, request_id, admission):
        """Progress relay for this turn, only when the phone advertised it (#153)."""
        if not getattr(self, "_client_tool_progress", False) or not isinstance(admission, str):
            return None
        return LocalTurnProgress(session_id=payload["session_id"], reply_to=payload["msg_id"],
                                 turn_id=request_id, admission_id=admission)

    async def _end_local_turn_progress(self, progress, reason):
        if progress is None or (frame := progress.end(reason)) is None:
            return
        with contextlib.suppress(Exception):
            await self._send_live_payload(frame)

    async def _run_local_owner(self, payload, profile, request_id, ready, receipt=None):
        admitted = receipt is not None
        progress = None
        try:
            async with self._connect_local_owner(profile) as client:
                attached = await client.rpc("session.resume", session_id=payload["session_id"])
                target = attached.get("session_id")
                if not isinstance(target, str) or not target:
                    raise ValueError("Owner returned no runtime session id")
                if receipt is not None:
                    # Replacement may finish before this observer attaches.
                    receipt = await client.rpc("prompt.receipt", session_id=target,
                                               admission_id=receipt["admission_id"], include_result=True)
                else:
                    receipt = await local_owner.submit(client, target, payload["content"],
                                                       request_id, _warn_private_import_once)
                admission = receipt["admission_id"]
                admitted = True
                ready.set()
                # #135: a confirmed turn re-arms the session's viewer hold, so a
                # phone continuing through a per-turn connection (fresh app run
                # after an adapter release) also keeps the session alive.
                self._ensure_local_viewer(target, profile)
                progress = self._local_turn_progress(payload, request_id, admission)
                if receipt["status"] == "terminal":
                    if receipt.get("outcome") in ("cancelled", "steered"):
                        return True
                    saved = await client.rpc("prompt.receipt", session_id=target,
                                             admission_id=admission, include_result=True)
                    result = saved.get("result")
                    content = result.get("final_response") if isinstance(result, dict) else None
                    await self._deliver_local_owner_reply(payload, request_id, content)
                    return True
                async with asyncio.timeout(6 * 3600):
                    while True:
                        frame = await client.events.get()
                        if isinstance(frame, BaseException):
                            raise local_owner.OwnerUnconfirmed("The Laptop disconnected. Check its transcript before sending again.")
                        params = frame.get("params") if isinstance(frame, dict) else None
                        if not isinstance(params, dict) or params.get("admission_id") != admission:
                            continue
                        if params.get("type") != "message.complete":
                            if progress is not None and (live := progress.observe(params)) is not None:
                                await self._send_live_payload(live)
                            continue
                        event_payload = params.get("payload") or {}
                        if event_payload.get("outcome") in ("cancelled", "steered"):
                            await self._end_local_turn_progress(progress, event_payload["outcome"])
                            return True
                        content = event_payload.get("text")
                        if content is None:
                            # A reply streamed to a Laptop viewer settles with no text; the
                            # committed receipt still holds it.
                            saved = await client.rpc("prompt.receipt", session_id=target,
                                                     admission_id=admission, include_result=True)
                            result = saved.get("result")
                            content = result.get("final_response") if isinstance(result, dict) else None
                        await self._end_local_turn_progress(progress, "complete")
                        await self._deliver_local_owner_reply(payload, request_id, content)
                        return True
        except local_owner.OwnerUnconfirmed as exc:
            await self._local_owner_error(payload, "owner_unconfirmed", str(exc))
        except Exception as exc:
            logger.warning("[hermes_bridge] local owner turn failed: %s: %s", type(exc).__name__, exc)
            await self._local_owner_error(payload,
                "owner_unconfirmed" if admitted else "owner_unavailable",
                "Couldn't receive the Laptop reply. Check its transcript before sending again." if admitted
                else "Couldn't submit to the Local chat owner. Continue it on the Laptop or try again later.")
            return None if admitted else False
        finally:
            ready.set()
            # Error, disconnect, timeout or cancellation: the phone's bars never outlive the turn.
            await self._end_local_turn_progress(progress, "error")

    async def _deliver_local_owner_reply(self, payload, request_id, content):
        if not isinstance(content, str):
            raise local_owner.OwnerUnconfirmed("The Laptop completed without reply text. Check its transcript.")
        reply_id = request_id + "-reply"
        result = await self._deliver(reply_id, {
            "role": "assistant", "content": content, "msg_id": reply_id,
            "reply_to": payload["msg_id"], "session_id": payload["session_id"],
        }, category="turn_complete", durable=True)
        if not result.success:
            raise local_owner.OwnerUnconfirmed("Couldn't deliver the Laptop reply. Check its transcript before sending again.")

    async def _rpc_sessions_continue(self, p: Dict[str, Any]) -> Any:
        """Eagerly bind a bridge continuation thread to a listed foreign session.

        Local sessions attach to the owner; only an unavailable owner requests a fork.
        """
        source_id = _require(p, "id", "missing_session_id")
        profile = await self._resolve_core_profile(p.get("core_profile"))
        if is_local_platform_id(source_id):
            return await self._continue_local_owned(source_id, profile)
        rows = await self._listed_bridge_sessions(
            profile, resolved_core_profile=profile, profile_resolved=True
        )
        source_row = next((row for row in rows if row.get("id") == source_id), None)
        if source_row is None:
            try:
                source_row = await self._fetch_session_row(source_id, profile)
            except Exception as exc:
                logger.warning(
                    "[hermes_bridge] sessions.continue detail lookup failed for %s: %s",
                    source_id,
                    type(exc).__name__,
                )
                raise _RpcError("session_not_continuable") from exc
        if is_local_owned_session(source_id, source_row):
            return await self._continue_local_owned(source_id, profile)
        if not source_row or (
            source_row.get("source") == "hermes_bridge" and not is_continued_row(source_row)
        ):
            raise _RpcError("session_not_continuable")
        thread_id = continuation_thread_id(source_id)
        source = self.build_source(chat_id=self._profile_id, user_id="mobile", thread_id=thread_id)
        if profile:
            source.profile = profile
        bound = await self._bind_foreign_continuation(source, source_id)
        if not bound:
            raise _RpcError("session_continue_failed")
        _remember_bounded(
            self._thread_phone_session, thread_id, source_id, _THREAD_PHONE_SESSION_LIMIT
        )
        return {"id": source_id, "continued": True}

    async def _rpc_session_control_read(self, p: Dict[str, Any]) -> Any:
        """Read goal/loop/heartbeat plus laptop-owned queued admissions (#150).

        Queued rows piggyback on this existing live-state RPC so the phone does
        not open a second poll loop; absent on non-local sessions / older hosts.
        """
        phone_id = _require(p, "id", "missing_session_id")
        profile = await self._resolve_core_profile(p.get("core_profile"))
        queued = await session_queued.read_queued(self, phone_id, profile)

        def _with_queued(result: Dict[str, Any]) -> Dict[str, Any]:
            if queued is not None:
                result = {**result, "queued": queued}
            return result

        try:
            session_id = await self._gateway_session_id(phone_id, profile, profile_resolved=True)
            try:
                from tui_gateway.methods_session_control import _snapshot_control
            except (ImportError, AttributeError) as exc:
                _warn_private_import_once("tui_gateway.methods_session_control._snapshot_control", exc)
                return _with_queued({"available": False})

            home_token = None
            if profile:
                from hermes_constants import reset_hermes_home_override, set_hermes_home_override
                try:
                    from hermes_cli.profiles import get_profile_dir
                except (ImportError, AttributeError) as exc:
                    _warn_private_import_once("hermes_cli.profiles.get_profile_dir", exc)
                    return _with_queued({"available": False})

                home_token = set_hermes_home_override(str(get_profile_dir(profile)))
            try:
                return _with_queued({"available": True, "control": _snapshot_control(session_id)})
            finally:
                if home_token is not None:
                    reset_hermes_home_override(home_token)
        except Exception as exc:
            logger.debug("[hermes_bridge] session control snapshot unavailable: %s", type(exc).__name__)
            return _with_queued({"available": False})

    async def _rpc_sessions_queued_steer(self, p: Dict[str, Any]) -> Any:
        return await session_queued.steer(self, p)

    async def _rpc_sessions_queued_replace(self, p: Dict[str, Any]) -> Any:
        return await session_queued.replace(self, p)

    async def _rpc_sessions_messages(self, p: Dict[str, Any]) -> Any:
        profile = await self._resolve_core_profile(p.get("core_profile"))
        session_id = await self._gateway_session_id(
            _require(p, "id", "missing_session_id"), profile, profile_resolved=True
        )
        path = f"/api/sessions/{quote(session_id, safe='')}/messages"
        if not any(key in p for key in ("limit", "offset", "order")):
            query = urlencode({"profile": profile}) if profile else ""
            data = await self._api.get_on_working_port(f"{path}?{query}" if query else path)
            if data is None:
                raise _RpcError("session_not_found")
            return _project_session_messages(data)
        try:
            limit = int(p.get("limit", 20))
            offset = int(p.get("offset", 0))
        except (TypeError, ValueError) as exc:
            raise _RpcError("invalid_history_page") from exc
        order = str(p.get("order", "latest"))
        if not 0 <= limit <= 500 or offset < 0 or order not in {"oldest", "latest"}:
            raise _RpcError("invalid_history_page")
        params = {"limit": limit, "offset": offset, "order": order}
        if profile:
            params["profile"] = profile
        query = urlencode(params)
        if limit == 0:
            data = await self._api.get_on_working_port(f"{path}?{query}")
            if data is None:
                raise _RpcError("session_not_found")
            return _project_session_messages(data)
        # Pages are counted in raw rows, but tool calls/results and internal
        # notices are projected away, so a 20-row page of a tool-heavy turn
        # can render as one bubble. Read a wider raw window and report the raw
        # rows consumed so the phone's offset stays raw-based.
        raw_limit = min(500, limit * 10)
        params["limit"] = raw_limit
        query = urlencode(params)
        data = await self._api.get_on_working_port(f"{path}?{query}")
        if data is None:
            raise _RpcError("session_not_found")
        if not isinstance(data, dict):
            return data
        raw_rows = data.get("messages")
        pagination = data.get("pagination") if isinstance(data.get("pagination"), dict) else {}
        returned = pagination.get("returned")
        if not isinstance(returned, int):
            returned = len(raw_rows) if isinstance(raw_rows, list) else 0
        projected = _project_session_messages(data)
        if not isinstance(projected, dict):
            return projected
        return {
            **projected,
            "pagination": {
                **pagination,
                "limit": limit,
                "offset": offset,
                "order": pagination.get("order", order),
                "returned": returned,
            },
        }

    async def _rpc_sessions_create(self, p: Dict[str, Any]) -> Any:
        """Id the phone keeps. The gateway row appears on the first message, keyed by this thread."""
        return {"id": new_bridge_chat_id()}

    async def _rpc_sessions_fork(self, p: Dict[str, Any]) -> Any:
        if "handoff_text" in p:
            handoff = p.get("handoff_text")
            title = p.get("title")
            profile = p.get("core_profile")
            if (
                not isinstance(handoff, str) or not handoff.strip() or len(handoff) > 4000
                or not isinstance(title, str) or len(title) > 200
                or not isinstance(profile, str) or not profile
            ):
                raise _RpcError("invalid_handoff")
            thread_id = new_bridge_chat_id()
            if not hasattr(self, "_pending_handoffs"):
                self._pending_handoffs = {}
            self._pending_handoffs[thread_id] = (
                f'[HANDOFF CONTEXT — from removed profile "{profile}" session "{title}"]\n'
                f"{handoff}\n[/HANDOFF CONTEXT]\n\n"
            )
            return {"id": thread_id, "title": f"↪ {title}", "forked_from": None}
        source_id = _require(p, "id", "missing_session_id")
        rows = await self._listed_bridge_sessions()
        source = next((row for row in rows if row.get("id") == source_id), None)
        if source is None and is_local_platform_id(source_id):
            try:
                source = await self._fetch_session_row(source_id)
            except Exception as exc:
                logger.warning(
                    "[hermes_bridge] sessions.fork detail lookup failed for %s: %s",
                    source_id,
                    type(exc).__name__,
                )
                raise _RpcError("session_not_forkable") from exc
        if not source or (
            source.get("source") == "hermes_bridge" and not is_local_owned_session(source_id, source)
        ):
            raise _RpcError("session_not_forkable")
        title = str(source.get("title") or source_id)
        page = await self._api.get(
            f"/api/sessions/{quote(source_id, safe='')}/messages?limit=40&order=latest"
        )
        projected = _project_session_messages(page)
        messages = projected.get("messages", []) if isinstance(projected, dict) else []
        visible = [m for m in messages if isinstance(m, dict) and m.get("role") in {"user", "assistant"}]
        visible = visible[-10:]
        lines = []
        remaining = 4000
        for message in visible:
            label = "User" if message.get("role") == "user" else "Assistant"
            text = str(message.get("content") or "")[:500]
            line = f"{label}: {text}"
            if len(line) > remaining:
                line = line[:remaining]
            if not line:
                break
            lines.append(line)
            remaining -= len(line) + 1
            if remaining <= 0:
                break
        handoff = "\n".join(lines)
        thread_id = new_bridge_chat_id()
        if not hasattr(self, "_pending_handoffs"):
            self._pending_handoffs = {}
        origin = "local" if is_local_owned_session(source_id, source) else source.get("source")
        self._pending_handoffs[thread_id] = (
            f'[HANDOFF CONTEXT — from {origin} session "{title}" ({source_id})]\n'
            f"{handoff}\n[/HANDOFF CONTEXT]\n\n"
        )
        return {"id": thread_id, "title": f"↪ {title}", "forked_from": source_id}

    async def _rpc_sessions_branch(self, p: Dict[str, Any]) -> Any:
        source_id = _require(p, "id", "missing_session_id")
        message_id = _require(p, "through_message_id", "missing_message_id")
        profile = await self._resolve_core_profile(p.get("core_profile"))
        stored_id = await self._gateway_session_id(source_id, profile, profile_resolved=True)
        query = {"limit": 100, "profile": profile} if profile else {"limit": 100}
        sessions = await self._api.get(f"/api/sessions?{urlencode(query)}")
        session_rows = sessions.get("sessions", []) if isinstance(sessions, dict) else []
        source = next((row for row in session_rows if isinstance(row, dict) and row.get("id") == stored_id), None)
        title = str((source or {}).get("title") or source_id)
        origin_source = (source or {}).get("source")

        path = f"/api/sessions/{quote(stored_id, safe='')}/messages"
        count = 0
        found = False
        offset = 0
        pages = 0
        seen_pages = set()
        while not found and pages < _BRANCH_MAX_PAGES:
            pages += 1
            params = {"limit": 500, "offset": offset, "order": "oldest"}
            if profile:
                params["profile"] = profile
            page = await self._api.get_on_working_port(f"{path}?{urlencode(params)}")
            if page is None:
                raise _RpcError("session_not_found")
            rows = page.get("messages", []) if isinstance(page, dict) else []
            if not isinstance(rows, list) or not rows:
                break
            signature = (
                str(rows[0].get("id")) if isinstance(rows[0], dict) else repr(rows[0]),
                str(rows[-1].get("id")) if isinstance(rows[-1], dict) else repr(rows[-1]),
                len(rows),
            )
            if signature in seen_pages:
                break
            seen_pages.add(signature)
            for row in rows:
                if not isinstance(row, dict):
                    continue
                role = row.get("role")
                if role not in {"user", "assistant"} or not self._branch_message_text(row.get("content")).strip():
                    continue
                count += 1
                if str(row.get("id")) == str(message_id):
                    found = True
                    break
            if found or len(rows) < 500:
                break
            offset += len(rows)
        if not found:
            raise _RpcError("message_not_found")

        resume_params = {"session_id": stored_id, "omit_messages": True}
        if profile:
            resume_params["profile"] = profile
        resumed = await self._local_rpc("session.resume", resume_params)
        live_id = resumed.get("session_id") if isinstance(resumed, dict) else None
        if not isinstance(live_id, str) or not live_id:
            raise _RpcError("session_resume_failed")
        try:
            branch = await self._local_rpc("session.branch", {
                "session_id": live_id,
                "count": count,
                "idempotency_key": f"{source_id}:{message_id}",
                **({"profile": profile} if profile else {}),
            })
        finally:
            await self._local_rpc("session.close", {
                "session_id": live_id,
                **({"profile": profile} if profile else {}),
            })
        child_id = branch.get("stored_session_id") if isinstance(branch, dict) else None
        if not isinstance(child_id, str) or not child_id:
            raise _RpcError("invalid_branch_response")
        branch_title = branch.get("title") if isinstance(branch, dict) else None
        info = branch.get("info") if isinstance(branch, dict) else None
        if isinstance(info, dict) and isinstance(info.get("source"), str):
            origin_source = info["source"]
        return {
            "id": child_id,
            "title": branch_title if isinstance(branch_title, str) and branch_title else title,
            "forked_from": source_id,
            "origin_source": origin_source,
        }

    @staticmethod
    def _branch_message_text(content: Any) -> str:
        if isinstance(content, list):
            chunks = []
            for part in content:
                if isinstance(part, str):
                    chunks.append(part)
                elif isinstance(part, dict) and isinstance(part.get("text"), str):
                    chunks.append(part["text"])
                elif isinstance(part, dict) and part.get("type"):
                    chunks.append("\n[image]" if part.get("type") == "image" else "\n")
            return "".join(chunks)
        if isinstance(content, dict):
            text = content.get("text")
            return text if isinstance(text, str) else "[image]" if content.get("type") == "image" else ""
        return "" if content is None else str(content)

    async def _rpc_sessions_switch(self, p: Dict[str, Any]) -> Any:
        # Hermes has no REST endpoint to switch active session context.
        # Navigation proceeds on the mobile side — just ack.
        return {"switched": True}

    async def _rpc_sessions_delete(self, p: Dict[str, Any]) -> Any:
        profile = await self._resolve_core_profile(p.get("core_profile"))
        session_id = await self._gateway_session_id(
            _require(p, "id", "missing_session_id"), profile, profile_resolved=True
        )
        path = f"/api/sessions/{session_id}"
        if profile:
            path += "?" + urlencode({"profile": profile})
        await self._api.request(path, method="DELETE")
        return {"deleted": True}

    async def _rpc_sessions_search(self, p: Dict[str, Any]) -> Any:
        q = str(p.get("q", "")).strip()
        limit = int(p.get("limit", 20))
        query = urlencode({"q": q, "limit": limit})
        return await self._api.get(f"/api/sessions/search?{query}")

    async def _rpc_sessions_export(self, p: Dict[str, Any]) -> Any:
        session_id = await self._gateway_session_id(_require(p, "id", "missing_session_id"))
        data = await self._api.get_on_working_port(f"/api/sessions/{session_id}/export")
        if data is None:
            raise _RpcError("session_not_found")
        return data

    async def _rpc_skills_toggle(self, p: Dict[str, Any]) -> Any:
        name = _require(p, "name", "missing_skill_name")
        body = {"name": name, "enabled": bool(p.get("enabled"))}
        profile_body = await self._profile_body(p)
        return await self._api.post(await self._profiled_url("/api/skills/toggle", p), body={**body, **profile_body}, method="PUT")

    async def _profile_scoping_supported(self) -> bool:
        cached = getattr(self, "_profile_scoping_cache", None)
        if cached is not None:
            return bool(cached)
        try:
            await self._local_rpc("mcp.servers.status", {"profile": "hermlink-probe-profile-does-not-exist"})
        except _LocalRpcError as exc:
            cached = exc.code == 4064 and "profile" in exc.message.lower() and "not found" in exc.message.lower()
        except Exception:
            return False
        else:
            cached = False
        self._profile_scoping_cache = bool(cached)
        return bool(cached)

    async def _profile_body(self, p: Dict[str, Any]) -> Dict[str, str]:
        profile = str(p.get("profile") or "").strip()
        if not profile:
            return {}
        profiles = await self._api.get("/api/profiles")
        rows = profiles.get("profiles", []) if isinstance(profiles, dict) else []
        match = next((r for r in rows if isinstance(r, dict) and r.get("name") == profile), None)
        if match is None:
            raise _RpcError("profile_not_found")
        is_default = bool(match.get("is_default") or profile == "default")
        if not is_default and not await self._profile_scoping_supported():
            raise _RpcError("profile_scoping_unavailable")
        return {"profile": profile}

    async def _profiled_url(self, path: str, p: Dict[str, Any]) -> str:
        body = await self._profile_body(p)
        return f"{path}?{urlencode(body)}" if body else path

    def _mcp_profile_is_served(self, profile: Optional[str]) -> bool:
        if not profile:
            return True
        current = self._own_core_profile_name()
        if profile == current:
            return True
        if not self._multiplex_profiles_enabled():
            return False
        try:
            return profile in (self._recorded_served_profiles() or [])
        except Exception as exc:
            _warn_private_import_once("hermes_cli.gateway_multiplex_served.recorded_served_profiles", exc)
            return False

    async def _resolve_core_profile(
        self, name: Optional[str], snapshot: Any = None, served: Any = None
    ) -> Optional[str]:
        """Resolve a non-default served Profile; reject unknown and Bot profiles."""
        if not isinstance(name, str) or not name.strip():
            return None
        name = name.strip()
        current = self._own_core_profile_name()
        if name in ("default", current):
            return None
        try:
            if snapshot is None:
                snapshot = await fetch_profiles_snapshot(self, include_sessions=False)
            if served is None:
                served = self._gateway_served_profiles()
            if not isinstance(served, (list, tuple, set)):
                raise RuntimeError("served profile snapshot unavailable")
        except Exception as exc:
            _warn_private_import_once("hermes_cli.gateway_multiplex_served.recorded_served_profiles", exc)
            raise _RpcError("profiles_unavailable") from exc
        try:
            row = next((row for row in snapshot.rows if row.get("name") == name), None)
        except Exception as exc:
            raise _RpcError("profiles_unavailable") from exc
        if not self._core_profile_row_is_served(row, served) or row.get("is_default"):
            raise _RpcError("profile_not_served")
        return name

    def _core_profile_row_is_served(self, row: Optional[Dict[str, Any]], served: Any) -> bool:
        """Whether a roster row is served by this gateway.

        Multiplex keeps the default row even when the recorded list only names
        secondaries. Standalone ``served`` is exactly ``[own]`` — never invent
        a default beside it.
        """
        if not (
            row
            and isinstance(row.get("name"), str)
            and row.get("name")
            and not (isinstance(row.get("ui_meta"), dict) and "hermes-bots" in row["ui_meta"])
        ):
            return False
        name = row["name"]
        if name in served:
            return True
        if not self._multiplex_profiles_enabled():
            return False
        return bool(row.get("is_default") or name == "default")

    async def _rpc_skills_content(self, p: Dict[str, Any]) -> Any:
        name = _require(p, "name", "missing_skill_name")
        profile_body = await self._profile_body(p)
        query = {"name": name, **profile_body}
        if isinstance(p.get("content"), str):
            return await self._api.post("/api/skills/content", body={"name": name, "content": p["content"], **profile_body}, method="PUT")
        if not profile_body:
            return await self._api.get(f"/api/skills/content?name={name}")
        return await self._api.get(f"/api/skills/content?{urlencode(query)}")

    async def _rpc_skills_hub_search(self, p: Dict[str, Any]) -> Any:
        q = str(p.get("q", "")).strip()
        limit = int(p.get("limit", 20))
        source = str(p.get("source", "all")).strip() or "all"
        profile_body = await self._profile_body(p)
        if not profile_body:
            return await self._api.get(f"/api/skills/hub/search?q={q}&limit={limit}&source={source}")
        query = {"q": q, "limit": limit, "source": source, **profile_body}
        return await self._api.get(f"/api/skills/hub/search?{urlencode(query)}")

    async def _rpc_skills_hub_install(self, p: Dict[str, Any]) -> Any:
        identifier = _require(p, "identifier", "missing_identifier")
        profile_body = await self._profile_body(p)
        return await self._api.post(await self._profiled_url("/api/skills/hub/install", p), body={"identifier": identifier, **profile_body})

    async def _rpc_skills_hub_uninstall(self, p: Dict[str, Any]) -> Any:
        name = _require(p, "name", "missing_skill_name")
        profile_body = await self._profile_body(p)
        return await self._api.post(await self._profiled_url("/api/skills/hub/uninstall", p), body={"name": name, **profile_body})

    async def _rpc_agent_status(self, p: Dict[str, Any]) -> Any:
        data = await self._api.get(await self._profiled_url("/api/status", p))
        try:
            stats = await self._api.get("/api/system/stats")
            if isinstance(data, dict) and isinstance(stats, dict):
                data = {**data, **stats}
        except Exception:
            pass
        return data

    async def _rpc_agent_set_model(self, p: Dict[str, Any]) -> Any:
        model = _require(p, "model", "missing_model")
        scope = str(p.get("scope", "main")).strip() or "main"
        provider = str(p.get("provider", "")).strip()
        profile_body = await self._profile_body(p)
        body = {"scope": scope, "provider": provider, "model": model, **profile_body}
        if "reasoning_effort" in p:
            effort = p["reasoning_effort"]
            if effort is not None and (not isinstance(effort, str) or effort not in {"none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"}):
                raise _RpcError("invalid_reasoning_effort")
            body["reasoning_effort"] = effort
        if "confirm_expensive_model" in p:
            if not isinstance(p["confirm_expensive_model"], bool):
                raise _RpcError("invalid_confirm_expensive_model")
            body["confirm_expensive_model"] = p["confirm_expensive_model"]
        return await self._api.post(
            await self._profiled_url("/api/model/set", p), body=body
        )

    async def _rpc_model_options(self, p: Dict[str, Any]) -> Any:
        options_url = await self._profiled_url("/api/model/options", p)
        oauth_url = await self._profiled_url("/api/providers/oauth", p)
        options_result, oauth_result = await asyncio.gather(
            self._api.get(options_url),
            self._api.get(oauth_url),
            return_exceptions=True,
        )
        if isinstance(options_result, BaseException):
            raise options_result
        if isinstance(oauth_result, BaseException):
            logger.debug(
                "[hermes_bridge] model.options oauth overlay skipped: %s",
                type(oauth_result).__name__,
            )
            return options_result
        if not isinstance(oauth_result, dict) or not isinstance(oauth_result.get("providers"), list):
            logger.debug("[hermes_bridge] model.options oauth overlay skipped: malformed catalog")
            return options_result
        if not isinstance(options_result, dict) or not isinstance(options_result.get("providers"), list):
            return options_result
        stale_ids = set()
        for entry in oauth_result["providers"]:
            if not isinstance(entry, dict):
                continue
            if entry.get("flow") != "device_code":
                continue
            status = entry.get("status")
            if not isinstance(status, dict) or status.get("logged_in") is not False:
                continue
            provider_id = entry.get("id")
            if isinstance(provider_id, str):
                stale_ids.add(provider_id)
        for row in options_result["providers"]:
            if not isinstance(row, dict):
                continue
            if row.get("authenticated") is not True:
                continue
            slug = row.get("slug")
            if slug not in stale_ids:
                continue
            if row.get("free_tier_row"):
                continue
            row["authenticated"] = False
            row["relogin_required"] = True
            if not row.get("warning"):
                row["warning"] = (
                    f"{row.get('name') or slug} login expired. "
                    f"Run `hermes auth add {slug}` on the laptop."
                )
        return options_result

    async def _rpc_usage_get(self, p: Dict[str, Any]) -> Any:
        days = p.get("days", 7)
        query = {"days": days, **await self._profile_body(p)}
        return await self._api.get(f"/api/analytics/usage?{urlencode(query)}")

    async def _rpc_agents_list(self, p: Dict[str, Any]) -> Any:
        deadline = asyncio.get_running_loop().time() + _AGENTS_SUBCALL_TIMEOUT

        async def bounded(awaitable):
            remaining = max(0.0, deadline - asyncio.get_running_loop().time())
            return await asyncio.wait_for(awaitable, timeout=remaining)

        from .bots_policy import fetch_profiles_snapshot, project_bot_row

        async def profiles_snapshot():
            if not bots_flag_enabled():
                return None
            try:
                return await bounded(fetch_profiles_snapshot(self, include_sessions=False))
            except Exception:
                return None

        async def cron_snapshot():
            try:
                value = await bounded(self._rpc_cron_list({}))
                return value if isinstance(value, list) else []
            except Exception:
                return None

        status, snapshot, live, cron_rows, profile_scoping = await asyncio.gather(
            bounded(self._api.get("/api/status")), profiles_snapshot(),
            bounded(self._local_rpc("session.active_list", {})), cron_snapshot(),
            bounded(self._profile_scoping_supported()),
            return_exceptions=True,
        )
        if isinstance(status, BaseException):
            status = None
        if isinstance(profile_scoping, BaseException):
            profile_scoping = False
        busy_ok = not isinstance(live, BaseException)
        live_rows = live.get("sessions", live.get("active", [])) if busy_ok and isinstance(live, dict) else []
        live_rows = [r for r in live_rows if isinstance(r, dict)]
        default = snapshot.default_row if snapshot else None
        bot_rows = list(snapshot.bots.values()) if snapshot else []
        cron_has_unowned = isinstance(cron_rows, list) and any(
            isinstance(job, dict) and not job.get("profile") for job in cron_rows
        )

        async def lookup(name):
            try:
                return name, await bounded(bot_chats.lookup_chat(self, name)), False
            except Exception:
                return name, None, True

        lookups = await asyncio.gather(*(lookup(str(row.get("name") or "")) for row in bot_rows))
        bot_sessions: Dict[str, Optional[str]] = {name: str(chat) if chat else None for name, chat, _ in lookups}
        lookup_failed = {name for name, _chat, failed in lookups if failed}

        def state_for(row: Dict[str, Any]) -> str:
            value = row.get("status")
            return "running" if value in ("working", "starting") else "needs_you" if value == "waiting" else "idle"

        matched_keys = {key for key in bot_sessions.values() if key}
        bot_state = {name: ("unknown" if name in lookup_failed else "idle") for name in bot_sessions}
        default_busy = "idle"
        if busy_ok:
            for live in live_rows:
                key = str(live.get("session_key") or "")
                state = state_for(live)
                for name, chat in bot_sessions.items():
                    if chat and key == chat and state != "idle":
                        bot_state[name] = state
                if key not in matched_keys:
                    if state == "running":
                        default_busy = "running"
                    elif state == "needs_you" and default_busy == "idle":
                        default_busy = "needs_you"
        if isinstance(status, dict) and status.get("gateway_busy"):
            default_busy = "running"

        default_name = str((default or {}).get("name") or "default")
        agents: List[Dict[str, Any]] = []
        for row, is_default in [(default or {"name": default_name, "display_name": default_name}, True)] + [(r, False) for r in bot_rows]:
            name = str(row.get("name") or "")
            busy = (default_busy if is_default else bot_state.get(name, "idle")) if busy_ok else "unknown"
            owned = [job for job in (cron_rows or []) if isinstance(job, dict) and job.get("profile") == name]
            if is_default and cron_rows is not None:
                failures = [job for job in owned if job.get("last_status") == "error"]
                latest = max(failures, key=lambda j: str(j.get("last_run_at") or ""), default=None)
                cron = {"failed_count": len(failures), "last_failed_job": latest.get("name") if latest else None,
                        "last_failed_at": latest.get("last_run_at") if latest else None}
            elif not is_default and cron_rows is not None and not cron_has_unowned:
                failures = [job for job in owned if job.get("last_status") == "error"]
                latest = max(failures, key=lambda j: str(j.get("last_run_at") or ""), default=None)
                cron = {"failed_count": len(failures), "last_failed_job": latest.get("name") if latest else None,
                        "last_failed_at": latest.get("last_run_at") if latest else None}
            else:
                cron = None
            bot = project_bot_row(row) if not is_default else None
            agents.append({"name": name, "display_name": (bot or {}).get("display_name") or row.get("display_name") or name, "is_default": is_default,
                           "model": (bot or {}).get("model") if bot else row.get("model"),
                           "face": ({"shape": bot["shape"], "color": bot["color"], "has_avatar": bot["has_avatar"]} if bot else None),
                           "busy": busy, "cron": cron})
        manifest = Path(__file__).with_name("plugin.yaml").read_text(encoding="utf-8")
        version_match = re.search(r"(?m)^version:\s*['\"]?([^\s'\"]+)", manifest)
        return {"hermes_version": status.get("version") if isinstance(status, dict) else None,
                "can_update_hermes": status.get("can_update_hermes") if isinstance(status, dict) else None,
                "plugin_version": version_match.group(1) if version_match else None,
                "profile_scoping": profile_scoping,
                "agents": agents}

    @staticmethod
    def _project_connector_status(row: Dict[str, Any]) -> Dict[str, Any]:
        allowed = ("name", "transport", "tools", "connected", "disabled", "status", "source", "plugin")
        projected: Dict[str, Any] = {}
        for key in allowed:
            value = row.get(key)
            if key in ("name", "plugin"):
                if isinstance(value, str):
                    projected[key] = _redact_sensitive_text(value, connector=True)[:160]
            elif key == "transport":
                if value in ("stdio", "http", "sse"):
                    projected[key] = value
                elif isinstance(value, str):
                    projected[key] = "other"
            elif key == "status":
                if value in ("connected", "disabled", "connecting", "failed", "lazy", "configured", "authentication_needed"):
                    projected[key] = value
                elif value == "auth_required":
                    projected[key] = "authentication_needed"
                elif isinstance(value, str):
                    projected[key] = "unknown"
            elif key == "source":
                if value in ("config", "plugin"):
                    projected[key] = value
            elif key == "tools":
                if isinstance(value, int) and not isinstance(value, bool):
                    projected[key] = max(0, value)
            elif isinstance(value, bool):
                projected[key] = value
        return projected

    async def _rpc_connector_health(self, p: Dict[str, Any]) -> Any:
        try:
            profile = await self._profile_body(p)
            raw = await self._local_rpc("mcp.servers.status", profile)
        except _LocalRpcError as exc:
            raise _RpcError("connector_unavailable") from exc
        if not isinstance(raw, dict) or not isinstance(raw.get("servers"), list):
            raise _RpcError("connector_unavailable")
        servers = [
            self._project_connector_status(row)
            for row in raw["servers"]
            if isinstance(row, dict) and isinstance(row.get("name"), str)
        ]
        if not self._mcp_profile_is_served(profile.get("profile")):
            for server in servers:
                server.pop("connected", None)
                server["status"] = "unavailable"
        return {
            "connectors": servers,
            "checked_at": raw.get("checked_at") if isinstance(raw.get("checked_at"), int) else None,
        }

    async def _rpc_connector_capabilities(self, p: Dict[str, Any]) -> Any:
        try:
            profile = await self._profile_body(p)
            await self._local_rpc("mcp.servers.status", profile)
        except _LocalRpcError:
            return {
                "available": False,
                "test": False,
                "reconnect": False,
                "reconnect_scope": None,
                "reason": "connector_unavailable",
            }
        except _RpcError as exc:
            reason = "offline" if str(exc) == "offline" else "connector_unavailable"
            return {
                "available": False,
                "test": False,
                "reconnect": False,
                "reconnect_scope": None,
                "reason": reason,
            }
        runner = getattr(self, "gateway_runner", None)
        if not self._mcp_profile_is_served(profile.get("profile")):
            return {"available": True, "test": False, "reconnect": False, "reconnect_scope": None,
                    "reason": "status_unavailable"}
        reconnect_supported = callable(getattr(runner, "_execute_mcp_reload", None))
        test_supported = False
        try:
            await self._local_rpc(
                "mcp.servers.test", {"name": f"__hermlink_probe_{secrets.token_hex(8)}"}
            )
            test_supported = True
        except _LocalRpcError as exc:
            # 4064 is the current method's normal "configured server not found"
            # response. JSON-RPC -32601 means this runtime predates the method.
            test_supported = exc.code != -32601
        config = getattr(runner, "config", None)
        return {
            "available": True,
            "test": test_supported,
            "reconnect": reconnect_supported,
            "reconnect_scope": (
                "profile" if reconnect_supported and getattr(config, "multiplex_profiles", False) else "all"
            ) if reconnect_supported else None,
            "reason": None,
        }

    async def _rpc_connector_test(self, p: Dict[str, Any]) -> Any:
        name = _require(p, "name", "missing_connector_name")
        current = await self._local_rpc("mcp.servers.status", {})
        rows = current.get("servers") if isinstance(current, dict) else None
        matches = [
            row
            for row in rows or []
            if isinstance(row, dict) and self._project_connector_status(row).get("name") == name
        ]
        if len(matches) != 1:
            raise _RpcError("connector_not_found")
        upstream_name = str(matches[0].get("name") or "")
        try:
            raw = await self._local_rpc("mcp.servers.test", {"name": upstream_name})
        except _LocalRpcError as exc:
            # Do not return upstream exception text; it can contain secret URLs,
            # headers, or tool output from a connector process.
            raise _RpcError("connector_test_failed") from exc
        if not isinstance(raw, dict):
            raise _RpcError("connector_test_failed")
        oauth_needed = raw.get("oauth_needed") is True
        token_present = raw.get("oauth_tokens_present")
        auth_needed = oauth_needed and token_present is False
        if raw.get("ok") is True:
            status = "healthy"
        elif auth_needed:
            status = "authentication_needed"
        else:
            status = "unavailable"
        tools = raw.get("tools")
        return {
            "name": name,
            "ok": raw.get("ok") is True,
            "status": status,
            "authentication_needed": auth_needed,
            "tool_count": len(tools) if isinstance(tools, list) else 0,
        }

    async def _rpc_connector_reconnect(self, p: Dict[str, Any]) -> Any:
        """Run Hermes' supported MCP reload, then return only projected live status."""
        name = _require(p, "name", "missing_connector_name")
        runner = getattr(self, "gateway_runner", None)
        reload_mcp = getattr(runner, "_execute_mcp_reload", None)
        if not callable(reload_mcp):
            raise _RpcError("connector_reconnect_unsupported")

        # Revalidate both the action and target immediately before mutation.
        capability = await self._rpc_connector_capabilities({})
        if capability.get("available") is not True or capability.get("reconnect") is not True:
            raise _RpcError("connector_reconnect_unsupported")
        before = await self._rpc_connector_health({})
        matches = [row for row in before["connectors"] if row.get("name") == name]
        if len(matches) != 1:
            raise _RpcError("connector_not_found")
        if matches[0].get("disabled") is True:
            raise _RpcError("connector_reconnect_unsupported")
        if matches[0].get("status") == "authentication_needed":
            raise _RpcError("connector_authentication_needed")

        event = MessageEvent(
            text="/reload-mcp",
            source=self.build_source(chat_id=self._profile_id, user_id="mobile"),
        )
        try:
            # Core owns teardown, rediscovery, cache refresh, and profile scoping.
            # Its human-readable result can contain private server details; discard it.
            await reload_mcp(event)
            health = await self._rpc_connector_health({})
        except Exception as exc:
            # Stable error only. Never project upstream exception text to the phone.
            logger.warning("[hermes_bridge] connector reload failed (%s)", type(exc).__name__)
            raise _RpcError("connector_reconnect_failed") from exc
        connector = next(
            (row for row in health["connectors"] if row.get("name") == name), None
        )
        return {"health": health, "connector": connector}

    def _cron_profile_query(self, p: Dict[str, Any]) -> str:
        profile = _require(p, "profile", "missing_profile")
        return urlencode({"profile": profile})

    async def _require_cron_owner(self, p: Dict[str, Any], id_key: str) -> str:
        profile = _require(p, "profile", "missing_profile")
        job_id = _require(p, id_key, "missing_job_id")
        raw = await self._api.get(f"/api/cron/jobs?{urlencode({'profile': profile})}")
        rows = raw.get("jobs", []) if isinstance(raw, dict) else raw
        row = next(
            (item for item in rows if isinstance(item, dict) and str(item.get("id")) == job_id),
            None,
        ) if isinstance(rows, list) else None
        owner = (row.get("profile") or row.get("profile_name")) if row else None
        if row and not owner:
            # This lookup is profile-scoped; some Hermes versions omit owner
            # metadata on the row, so its presence still proves that scope.
            owner = profile
        if owner and owner != profile:
            raise _RpcError("cron_owner_mismatch")
        if not owner and profile != "default":
            raise _RpcError("cron_owner_unverified")
        return profile

    async def _rpc_cron_notes(self, p: Dict[str, Any], *, capabilities: bool = False,
                              action: str = "read") -> Any:
        from .cron_notes import access_notes
        profile = _require(p, "profile", "missing_profile")
        job_id = _require(p, "job_id", "missing_job_id")
        return await asyncio.to_thread(access_notes, profile, job_id, capabilities=capabilities,
                                       action=action, key=p.get("key"), value=p.get("value"))

    async def _rpc_cron_notes_set(self, p: Dict[str, Any]) -> Any:
        return await self._rpc_cron_notes(p, action="set")

    async def _rpc_cron_notes_delete(self, p: Dict[str, Any]) -> Any:
        return await self._rpc_cron_notes(p, action="delete")

    async def _rpc_cron_notes_capabilities(self, p: Dict[str, Any]) -> Any:
        return await self._rpc_cron_notes(p, capabilities=True)

    async def _rpc_cron_profiles(self, p: Dict[str, Any]) -> Any:
        raw = await self._api.get("/api/profiles")
        rows = raw.get("profiles") if isinstance(raw, dict) else None
        if not isinstance(rows, list):
            raise _RpcError("cron_profiles_unavailable")
        return sorted(
            {str(row["name"]).strip() for row in rows if isinstance(row, dict) and row.get("name")}
        )

    async def _rpc_cron_capabilities(self, p: Dict[str, Any]) -> Any:
        try:
            openapi = await self._api.get("/openapi.json")
            await self._rpc_cron_profiles({})
        except Exception:
            return {"available": False, "continuity": False, "reason": "cron_unavailable"}
        components = openapi.get("components") if isinstance(openapi, dict) else None
        schemas = components.get("schemas", {}) if isinstance(components, dict) else {}
        create_fields = schemas.get("CronJobCreate", {}).get("properties", {})
        return {
            "available": True,
            "continuity": "context_from" in create_fields,
            "reason": None if "context_from" in create_fields else "continuity_unsupported",
        }

    @staticmethod
    def _project_cron_job(row: Dict[str, Any]) -> Dict[str, Any]:
        allowed = (
            "id", "name", "schedule", "schedule_display", "next_run_at", "last_run_at",
            "enabled", "state", "paused_at", "prompt", "skills", "deliver", "context_from",
            "last_status", "last_error", "catch_up",
        )
        projected = {key: row[key] for key in allowed if key in row}
        if isinstance(projected.get("last_error"), str):
            projected["last_error"] = _redact_sensitive_text(projected["last_error"])[:200]
        owner = row.get("profile") or row.get("profile_name")
        if not owner and row.get("is_default_profile"):
            owner = "default"
        if owner:
            projected["profile"] = str(owner)
        return projected

    async def _rpc_cron_list(self, p: Dict[str, Any]) -> Any:
        try:
            profiles = await self._rpc_cron_profiles({})
        except Exception:
            # Old dashboard versions can still serve their aggregate list. Rows
            # without an owner remain visibly unscoped and cannot be mutated by
            # the owner-aware mobile UI.
            raw = await self._api.get("/api/cron/jobs")
            rows = raw.get("jobs", []) if isinstance(raw, dict) else raw
            return [self._project_cron_job(row) for row in rows if isinstance(row, dict)]
        jobs: List[Dict[str, Any]] = []
        responses = await asyncio.gather(*(
            self._api.get(f"/api/cron/jobs?{urlencode({'profile': profile})}") for profile in profiles
        ))
        for profile, raw in zip(profiles, responses):
            rows = raw.get("jobs", []) if isinstance(raw, dict) else raw
            if not isinstance(rows, list):
                continue
            for row in rows:
                if isinstance(row, dict):
                    projected = self._project_cron_job(row)
                    projected["profile"] = profile
                    jobs.append(projected)
        return jobs

    async def _rpc_cron_action(self, p: Dict[str, Any], action: str) -> Any:
        job_id = quote(_require(p, "id", "missing_job_id"), safe="")
        await self._require_cron_owner(p, "id")
        query = self._cron_profile_query(p)
        try:
            return await self._api.post(f"/api/cron/jobs/{job_id}/{action}?{query}")
        except urllib.error.HTTPError as exc:
            # Older Hermes has no cancel route (404/405). On >=0.22.6 the same
            # path returns 404 {"detail":"Job not found"} for an unknown job —
            # keep that as a not-found error, not "unsupported".
            if action == "cancel" and exc.code in (404, 405):
                detail = _http_error_detail(exc)
                if exc.code == 404 and "job not found" in detail.lower():
                    raise _RpcError(detail) from exc
                raise _RpcError("unsupported") from exc
            raise

    async def _rpc_cron_create(self, p: Dict[str, Any]) -> Any:
        schedule = _require(p, "schedule", "missing_schedule")
        body: Dict[str, Any] = {"schedule": schedule}
        for key in ("prompt", "name", "deliver", "context_from"):
            if key in p:
                body[key] = p[key] if key == "context_from" else str(p[key])
        if "catch_up" in p:
            body["catch_up"] = p["catch_up"]
        skills = p.get("skills")
        if skills:
            body["skills"] = skills if isinstance(skills, list) else [str(skills)]
        return await self._api.post(
            f"/api/cron/jobs?{self._cron_profile_query(p)}", body=body
        )

    async def _rpc_cron_edit(self, p: Dict[str, Any]) -> Any:
        job_id = _require(p, "id", "missing_job_id")
        updates: Dict[str, Any] = {
            k: p[k] for k in ("schedule", "prompt", "name", "deliver", "context_from") if k in p
        }
        if "skills" in p:
            skills = p.get("skills")
            updates["skills"] = skills if isinstance(skills, list) else ([str(skills)] if skills else [])
        if "catch_up" in p:
            # true / false / None → JSON null (Hermes default missed-run policy).
            updates["catch_up"] = p["catch_up"]
        if not updates:
            raise _RpcError("no_updates")
        await self._require_cron_owner(p, "id")
        query = self._cron_profile_query(p)
        return await self._api.post(
            f"/api/cron/jobs/{quote(job_id, safe='')}?{query}",
            body={"updates": updates},
            method="PUT",
        )

    async def _rpc_cron_delete(self, p: Dict[str, Any]) -> Any:
        # (#46) DELETE on the bare job resource, unlike pause/resume/trigger's
        # POST-to-an-action-sub-path — matches upstream's real REST route
        # (hermes_cli/web_routers/cron.py), not a _rpc_cron_action suffix-call.
        job_id = _require(p, "id", "missing_job_id")
        await self._require_cron_owner(p, "id")
        query = self._cron_profile_query(p)
        return await self._api.post(
            f"/api/cron/jobs/{quote(job_id, safe='')}?{query}", method="DELETE"
        )

    async def _rpc_cron_runs(self, p: Dict[str, Any]) -> Any:
        job_id = _require(p, "job_id", "missing_job_id")
        limit = int(p.get("limit", 20))
        profile = await self._require_cron_owner(p, "job_id")
        query = urlencode({"limit": str(limit), "profile": profile})
        return await self._api.get(f"/api/cron/jobs/{quote(job_id, safe='')}/runs?{query}")

    async def _rpc_runs_start(self, p: Dict[str, Any]) -> Any:
        run_data = await self._api.post("/v1/runs", body=p)
        run_id = str(run_data.get("run_id") or run_data.get("id") or "").strip()
        if not run_id:
            raise _RpcError("no_run_id_in_response")
        # The mobile client opens its profile stream before issuing runs.start
        # (lib/hermes-rpc.ts), so spawning the event relay before the rpc
        # response frame goes out cannot lose events.
        self._active_run_tasks[run_id] = asyncio.ensure_future(self._stream_run_events(run_id))
        return {"run_id": run_id}

    async def _rpc_runs_stop(self, p: Dict[str, Any]) -> Any:
        run_id = str(p.get("run_id", "")).strip()
        task = self._active_run_tasks.pop(run_id, None)
        if task:
            task.cancel()
        try:
            await self._api.post(f"/v1/runs/{run_id}/stop")
        except Exception:
            pass
        return {"stopped": True}

    async def _rpc_approval_resolve(self, p: Dict[str, Any]) -> Any:
        run_id = str(p.get("run_id", "")).strip()
        approval_id = str(p.get("approval_id", "")).strip()
        if not run_id or not approval_id:
            raise _RpcError("missing_run_id_or_approval_id")
        decision = str(p.get("decision", "approve")).strip()
        result = await self._api.post(f"/v1/runs/{run_id}/approval/{approval_id}/{decision}")
        self._evict_approval(approval_id)
        return result

    async def _rpc_approvals_list(self, p: Dict[str, Any]) -> Any:
        """Return the in-process approval cache. No HTTP — /v1/approvals
        does not exist on Hermes; entries arrive via approval.request SSE
        on runs this adapter started (see `_cache_approval_request`)."""
        return list(self._approvals_cache().values())

    async def _rpc_memory_list(self, p: Dict[str, Any]) -> Any:
        """(#49) Merges MEMORY.md (general declarative memory) and USER.md
        (what Hermes has learned about the user — tools/memory_tool.py)
        into one list, tagged by `source` so the UI can distinguish them.
        Either file missing is not an error — a fresh install may have
        neither yet."""
        out: List[Dict[str, Any]] = []
        paths = (_MEMORY_PATH, _USER_MD_PATH)
        if p.get("profile"):
            profile = _require(p, "profile", "profile_not_found")
            await self._profile_body(p)
            try:
                from hermes_cli.profiles import get_profile_dir
                memories = Path(get_profile_dir(profile)) / "memories"
            except (ImportError, ValueError, FileNotFoundError) as exc:
                if isinstance(exc, ImportError):
                    _warn_private_import_once("hermes_cli.profiles.get_profile_dir", exc)
                raise _RpcError("profile_not_found") from exc
            paths = (str(memories / "MEMORY.md"), str(memories / "USER.md"))
        for path, source in zip(paths, ("memory", "user")):
            try:
                entries = _read_entries(path)
            except FileNotFoundError:
                continue
            out.extend({"id": _memory_entry_id(e), "content": e, "source": source} for e in entries)
        return out

    async def _rpc_memory_delete(self, p: Dict[str, Any]) -> Any:
        """(#49) Deletes from whichever of MEMORY.md/USER.md actually
        contains the id — the phone doesn't know (or need to know) which
        file an entry came from beyond the `source` tag memory.list returned."""
        entry_id = _require(p, "id", "missing_id")
        paths = (_MEMORY_PATH, _USER_MD_PATH)
        if p.get("profile"):
            profile = _require(p, "profile", "profile_not_found")
            await self._profile_body(p)
            try:
                from hermes_cli.profiles import get_profile_dir
                memories = Path(get_profile_dir(profile)) / "memories"
            except (ImportError, ValueError, FileNotFoundError) as exc:
                if isinstance(exc, ImportError):
                    _warn_private_import_once("hermes_cli.profiles.get_profile_dir", exc)
                raise _RpcError("profile_not_found") from exc
            paths = (str(memories / "MEMORY.md"), str(memories / "USER.md"))
        for path in paths:
            try:
                entries = _read_entries(path)
            except FileNotFoundError:
                continue
            found = False
            kept: List[str] = []
            for e in entries:
                if _memory_entry_id(e) == entry_id:
                    found = True
                else:
                    kept.append(e)
            if not found:
                continue
            with open(path, "w", encoding="utf-8") as f:
                f.write("\n§\n".join(kept))
            return {"deleted": True}
        raise _RpcError("memory_entry_not_found")

    # ------------------------------------------------------------------
    # Write-approval RPCs (PRD_Features.md §2.7). Distinct from memory.list/
    # memory.delete above (that pair edits the committed MEMORY.md directly).
    # These operate on Hermes's *staged* write-approval queue.
    #
    # No REST endpoint exists for this on Hermes core (unlike cron/model/etc,
    # which proxy to the dashboard API) — write-approval is only exposed via
    # in-process functions (tools.write_approval, tools.memory_tool,
    # tools.skill_manager_tool) that the gateway's own /memory and /skills
    # slash-command handlers call directly (gateway/slash_commands.py
    # _handle_memory_command/_handle_skills_command). Since this adapter runs
    # in the same process as the gateway (it already imports
    # gateway.platforms.base directly), we call the same functions rather
    # than inventing an HTTP proxy for something that has no HTTP surface.
    # ------------------------------------------------------------------

    async def _rpc_memory_pending(self, p: Dict[str, Any]) -> Any:
        from tools import write_approval as wa
        return [_pending_summary(r) for r in wa.list_pending(wa.MEMORY)]

    async def _rpc_memory_approve(self, p: Dict[str, Any]) -> Any:
        entry_id = _require(p, "id", "missing_id")
        from tools import write_approval as wa
        from tools.memory_tool import apply_memory_pending, load_on_disk_store

        rec = wa.get_pending(wa.MEMORY, entry_id)
        if not rec:
            raise _RpcError("pending_not_found")
        # No live agent in this process — build a fresh on-disk store the
        # same way the gateway's own /memory approve handler does, so the
        # applied write honors the same configured char limits.
        store = load_on_disk_store()
        result = apply_memory_pending(rec.get("payload", {}), store)
        if not result.get("success"):
            raise _RpcError(str(result.get("error") or "apply_failed"))
        wa.discard_pending(wa.MEMORY, entry_id)
        return {"approved": True}

    async def _rpc_memory_reject(self, p: Dict[str, Any]) -> Any:
        entry_id = _require(p, "id", "missing_id")
        from tools import write_approval as wa
        if not wa.discard_pending(wa.MEMORY, entry_id):
            raise _RpcError("pending_not_found")
        return {"rejected": True}

    async def _rpc_skills_pending(self, p: Dict[str, Any]) -> Any:
        from tools import write_approval as wa
        return [_pending_summary(r) for r in wa.list_pending(wa.SKILLS)]

    async def _rpc_skills_pending_approve(self, p: Dict[str, Any]) -> Any:
        entry_id = _require(p, "id", "missing_id")
        from tools import write_approval as wa
        from tools.skill_manager_tool import apply_skill_pending

        rec = wa.get_pending(wa.SKILLS, entry_id)
        if not rec:
            raise _RpcError("pending_not_found")
        result = json.loads(apply_skill_pending(rec.get("payload", {})))
        if not result.get("success"):
            raise _RpcError(str(result.get("error") or "apply_failed"))
        wa.discard_pending(wa.SKILLS, entry_id)
        return {"approved": True}

    async def _rpc_skills_pending_reject(self, p: Dict[str, Any]) -> Any:
        entry_id = _require(p, "id", "missing_id")
        from tools import write_approval as wa
        if not wa.discard_pending(wa.SKILLS, entry_id):
            raise _RpcError("pending_not_found")
        return {"rejected": True}

    async def _rpc_skills_pending_diff(self, p: Dict[str, Any]) -> Any:
        entry_id = _require(p, "id", "missing_id")
        from tools import write_approval as wa
        rec = wa.get_pending(wa.SKILLS, entry_id)
        if not rec:
            raise _RpcError("pending_not_found")
        return {"diff": wa.skill_pending_diff(rec)}

    async def _rpc_client_capabilities(self, p: Dict[str, Any]) -> Any:
        """Phone advertises playback support; adapter replies with live_stt.

        Same fail-closed default as relay supported_ops: absent/false means
        the peer does not have the feature.
        """
        if p.get("streaming_tts") is True:
            self._client_streaming_tts = True
        if p.get("tool_progress") is True:
            self._client_tool_progress = True
        live_stt = await self._probe_live_stt(p)
        return {
            "streaming_tts": bool(self._client_streaming_tts),
            "live_stt": live_stt,
            "tool_progress": bool(getattr(self, "_client_tool_progress", False)),
        }

    async def _probe_live_stt(self, p: Dict[str, Any]) -> bool:
        """Cheap probe under the chat's profile scope; False on any failure."""
        try:
            from tools.transcription_streaming import streaming_available

            profile = None
            if isinstance(p.get("core_profile"), str) and p.get("core_profile"):
                try:
                    profile = await self._resolve_core_profile(p.get("core_profile"))
                except _RpcError:
                    profile = None

            def _check() -> bool:
                return bool(streaming_available())

            if profile:
                return await self._run_under_profile(profile, _check)
            return await asyncio.to_thread(_check)
        except Exception as exc:
            logger.debug("[hermes_bridge] live_stt probe failed: %s", exc)
            return False

    async def _run_under_profile(self, profile: Optional[str], fn: Callable[[], Any]) -> Any:
        """Run ``fn`` in a worker under Hermes' config-only profile scope."""
        def _scoped():
            if not profile:
                return fn()
            try:
                from hermes_cli.web_server_profiles import _config_profile_scope
            except ImportError:
                return fn()
            with _config_profile_scope(profile):
                return fn()

        return await asyncio.to_thread(_scoped)

    async def _send_stt_frame(self, role: str, stream_id: str, **extra: Any) -> None:
        payload: Dict[str, Any] = {"role": role, "content": "", "stream_id": stream_id}
        payload.update(extra)
        await self._send_live_payload(payload)

    async def _cancel_stt_session(
        self, stream_id: str, *, reason: str, emit_error: bool = False
    ) -> None:
        live = self._stt_sessions.pop(stream_id, None)
        if live is None:
            return
        live.cancelled = True
        if live.duration_task and not live.duration_task.done():
            live.duration_task.cancel()
        try:
            await asyncio.to_thread(live.session.cancel)
        except Exception as exc:
            logger.debug("[hermes_bridge] stt cancel failed: %s", exc)
        if emit_error:
            await self._send_stt_frame("stt_error", stream_id, message=reason)

    async def _cancel_all_stt_sessions(self, reason: str) -> None:
        for stream_id in list(getattr(self, "_stt_sessions", {}).keys()):
            await self._cancel_stt_session(stream_id, reason=reason, emit_error=False)

    async def _rpc_stt_stream_start(self, p: Dict[str, Any]) -> Any:
        stream_id = _require(p, "stream_id", "missing_stream_id")
        sample_rate = p.get("sample_rate")
        try:
            rate = int(sample_rate)
        except (TypeError, ValueError):
            raise _RpcError("invalid_sample_rate") from None
        if not 8000 <= rate <= 48000:
            raise _RpcError("invalid_sample_rate")
        # Cap one live session per chat — cancel any previous before opening.
        for existing_id in list(self._stt_sessions.keys()):
            await self._cancel_stt_session(existing_id, reason="replaced", emit_error=True)

        profile = None
        if isinstance(p.get("core_profile"), str) and p.get("core_profile"):
            try:
                profile = await self._resolve_core_profile(p.get("core_profile"))
            except _RpcError:
                profile = None

        loop = asyncio.get_running_loop()

        def _open():
            from tools.transcription_streaming import open_streaming_session

            def on_partial(text: str) -> None:
                live = self._stt_sessions.get(stream_id)
                if live is None or live.cancelled or live.ended:
                    return
                live.mark_partial()
                loop.call_soon_threadsafe(
                    lambda: asyncio.ensure_future(
                        self._send_stt_frame("stt_partial", stream_id, text=text)
                    )
                )

            def _do_open():
                return open_streaming_session(on_partial=on_partial)

            if profile:
                try:
                    from hermes_cli.web_server_profiles import _config_profile_scope
                except ImportError:
                    return _do_open()
                with _config_profile_scope(profile):
                    return _do_open()
            return _do_open()

        session = await asyncio.to_thread(_open)
        if session is None:
            await self._send_stt_frame(
                "stt_error", stream_id, message="no live STT for the configured provider"
            )
            return {"ok": False, "live_stt": False}

        session.set_input_rate(rate)
        live = LiveSttSession(stream_id=stream_id, session=session)
        self._stt_sessions[stream_id] = live

        async def _duration_cap() -> None:
            try:
                await asyncio.sleep(STT_MAX_DURATION_S)
                if stream_id in self._stt_sessions:
                    await self._cancel_stt_session(
                        stream_id, reason="duration_cap", emit_error=True
                    )
            except asyncio.CancelledError:
                return

        live.duration_task = asyncio.ensure_future(_duration_cap())
        return {"ok": True, "live_stt": True}

    async def _rpc_stt_stream_audio(self, p: Dict[str, Any]) -> Any:
        stream_id = _require(p, "stream_id", "missing_stream_id")
        pcm_b64 = p.get("pcm_b64")
        if not isinstance(pcm_b64, str) or not pcm_b64:
            raise _RpcError("missing_pcm")
        live = self._stt_sessions.get(stream_id)
        if live is None or live.cancelled or live.ended:
            raise _RpcError("stt_stream_not_found")
        if stt_expired(live):
            await self._cancel_stt_session(stream_id, reason="duration_cap", emit_error=True)
            raise _RpcError("stt_stream_expired")
        try:
            pcm = base64.b64decode(pcm_b64, validate=False)
        except Exception as exc:
            raise _RpcError("invalid_pcm") from exc
        try:
            seq = p.get("seq")
            if not isinstance(seq, int) or seq < 0:
                raise _RpcError("invalid_seq")
            async with live.lock:
                if live.ended or live.cancelled:
                    raise _RpcError("stt_stream_not_found")
                if seq < live.next_seq:
                    return {"ok": True}
                if seq > live.next_seq + 16:
                    raise _RpcError("stt_sequence_too_far_ahead")
                live.pending.setdefault(seq, pcm)
                while live.next_seq in live.pending:
                    await asyncio.to_thread(live.session.push_audio, live.pending.pop(live.next_seq))
                    live.next_seq += 1
                live.audio_changed.set()
        except Exception as exc:
            await self._cancel_stt_session(stream_id, reason=str(exc), emit_error=True)
            raise _RpcError("stt_push_failed") from exc
        return {"ok": True}

    async def _rpc_stt_stream_end(self, p: Dict[str, Any]) -> Any:
        stream_id = _require(p, "stream_id", "missing_stream_id")
        live = self._stt_sessions.get(stream_id)
        if live is None:
            raise _RpcError("stt_stream_not_found")
        async with live.lock:
            if live.ended or live.cancelled:
                return {"ok": True}
            last_seq = p.get("last_seq")
            if last_seq is not None and (not isinstance(last_seq, int) or last_seq < -1):
                raise _RpcError("invalid_last_seq")
            deadline = asyncio.get_running_loop().time() + 2.0
            while last_seq is not None and live.next_seq <= last_seq:
                live.audio_changed.clear()
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                # Release the lock so late audio RPCs can drain the missing sequences.
                live.lock.release()
                try:
                    await asyncio.wait_for(live.audio_changed.wait(), remaining)
                except asyncio.TimeoutError:
                    break
                finally:
                    await live.lock.acquire()
                if live.cancelled or live.ended:
                    return {"ok": True}
            live.ended = True
            if live.duration_task and not live.duration_task.done():
                live.duration_task.cancel()

            profile = None
            if isinstance(p.get("core_profile"), str) and p.get("core_profile"):
                try:
                    profile = await self._resolve_core_profile(p.get("core_profile"))
                except _RpcError:
                    profile = None

            def _finalize():
                if profile:
                    try:
                        from hermes_cli.web_server_profiles import _config_profile_scope
                    except ImportError:
                        return live.session.finalize()
                    with _config_profile_scope(profile):
                        return live.session.finalize()
                return live.session.finalize()

            result = await asyncio.to_thread(_finalize)
        self._stt_sessions.pop(stream_id, None)
        if result.get("success"):
            await self._send_stt_frame(
                "stt_final",
                stream_id,
                transcript=str(result.get("transcript") or ""),
                provider=str(result.get("provider") or ""),
            )
        else:
            await self._send_stt_frame(
                "stt_error",
                stream_id,
                message=str(result.get("error") or "transcription failed"),
            )
        return {"ok": True}

    async def _rpc_stt_stream_cancel(self, p: Dict[str, Any]) -> Any:
        stream_id = _require(p, "stream_id", "missing_stream_id")
        await self._cancel_stt_session(stream_id, reason="cancelled", emit_error=False)
        return {"ok": True}

    async def _rpc_chat_stop(self, p: Dict[str, Any]) -> Any:
        """Abort the in-flight chat turn (PRD_Features.md §2.6).

        No adapter-side interrupt plumbing needed: Hermes core already
        handles ``/stop`` centrally (gateway/slash_commands.py
        _handle_stop_command, reached via the same command dispatch every
        platform's incoming text goes through) — it looks up the run by
        session key, interrupts it, and force-clears the session lock, safe
        to call even with no active run. Synthesizing "/stop" and routing it
        through handle_message() (the exact path _receive_loop uses for
        every normal incoming message) gets all of that for free.
        """
        event = MessageEvent(
            text="/stop",
            source=self.build_source(chat_id=self._profile_id, user_id="mobile"),
        )
        thread_id = p.get("thread_id")
        mapped_core_profile = (
            getattr(self, "_thread_core_profile", {}).get(thread_id)
            if isinstance(thread_id, str)
            else None
        )
        core_profile = mapped_core_profile
        if core_profile is None:
            core_profile = await self._resolve_core_profile(p.get("core_profile"))
        if core_profile:
            event.source.profile = core_profile
        await self.handle_message(event)
        return {"stopped": True}

    def _get_local_ws_lock(self) -> asyncio.Lock:
        lock = getattr(self, "_local_ws_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._local_ws_lock = lock
        return lock

    def _local_ws_pending_map(self) -> Dict[int, asyncio.Future]:
        pending = getattr(self, "_local_ws_pending", None)
        if pending is None:
            pending = {}
            self._local_ws_pending = pending
        return pending

    def _fail_local_ws_pending(self, exc: Optional[BaseException] = None) -> None:
        pending = getattr(self, "_local_ws_pending", None)
        if not pending:
            return
        futures = list(pending.values())
        pending.clear()
        for fut in futures:
            if fut.done():
                continue
            try:
                if isinstance(exc, (_RpcError, _LocalRpcError)):
                    fut.set_exception(exc)
                else:
                    fut.set_exception(_RpcError("bots_unavailable"))
            except Exception:
                pass

    def _start_local_ws_reader(self, ws: Any) -> asyncio.Task:
        reader = getattr(self, "_local_ws_reader", None)
        if reader is not None and not reader.done():
            return reader
        task = asyncio.ensure_future(self._local_ws_reader_loop(ws))
        self._local_ws_reader = task
        return task

    async def _local_ws_reader_loop(self, ws: Any) -> None:
        """One reader per local ws connection; demux responses by request id."""
        try:
            while True:
                raw = await ws.recv()
                try:
                    msg = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                if not isinstance(msg, dict):
                    continue
                rid = msg.get("id")
                if rid is None:
                    # Server-pushed event frame, not a response to a call.
                    continue
                fut = self._local_ws_pending_map().pop(rid, None)
                if fut is None or fut.done():
                    continue
                if "error" in msg:
                    err = msg.get("error")
                    if isinstance(err, dict):
                        fut.set_exception(
                            _LocalRpcError(
                                int(err.get("code") or 0),
                                str(err.get("message") or "error"),
                            )
                        )
                    else:
                        fut.set_exception(_RpcError("bots_unavailable"))
                else:
                    fut.set_result(msg.get("result"))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if getattr(self, "_local_ws", None) is ws:
                self._fail_local_ws_pending(exc)
        finally:
            if getattr(self, "_local_ws", None) is ws:
                self._local_ws = None
            if getattr(self, "_local_ws_reader", None) is asyncio.current_task():
                self._local_ws_reader = None
            self._fail_local_ws_pending()

    async def _close_local_ws(self) -> None:
        ws = getattr(self, "_local_ws", None)
        reader = getattr(self, "_local_ws_reader", None)
        self._local_ws = None
        self._local_ws_reader = None
        self._fail_local_ws_pending()
        if reader is not None and not reader.done() and reader is not asyncio.current_task():
            reader.cancel()
            try:
                await reader
            except (asyncio.CancelledError, Exception):
                pass
        if ws is None:
            return
        try:
            await ws.close()
        except Exception:
            pass

    async def _ensure_local_ws(self) -> None:
        """Open the dashboard JSON-RPC door. Isolated from the relay socket.

        Connection failures raise _RpcError with offline or bots_unavailable.
        The connection lock only serializes dialing; request/response work
        runs concurrently through the reader task.
        """
        ws = getattr(self, "_local_ws", None)
        if ws is not None:
            reader = getattr(self, "_local_ws_reader", None)
            if reader is None or reader.done():
                self._local_ws_reader = None
                self._start_local_ws_reader(ws)
            return
        async with self._get_local_ws_lock():
            ws = getattr(self, "_local_ws", None)
            if ws is not None:
                reader = getattr(self, "_local_ws_reader", None)
                if reader is None or reader.done():
                    self._local_ws_reader = None
                    self._start_local_ws_reader(ws)
                return
            # This adapter does not enable multiplexed gateway credentials.
            last_exc: Optional[Exception] = None
            saw_dashboard = False
            # Dashboard candidates, not ports_to_probe(): `/api/ws` is a
            # dashboard route, and api_server's port serves no HTML to scrape
            # a token from. Discovery runs off the event loop.
            for port in await self._api.dashboard_candidates_async():
                token = await self._api.token(port)
                if not token:
                    continue
                saw_dashboard = True
                url = f"ws://localhost:{port}/api/ws?token={token}"
                try:
                    connected = await asyncio.wait_for(
                        websockets.connect(
                            url,
                            max_size=32 * 1024 * 1024,
                            ping_interval=20,
                            ping_timeout=20,
                        ),
                        timeout=10,
                    )
                    self._local_ws = connected
                    self._start_local_ws_reader(connected)
                    logger.info("[hermes_bridge] local ws door connected on :%d", port)
                    return
                except Exception as exc:
                    last_exc = exc
                    # Gone or refused: if this was the cached port, drop it so
                    # the next candidates()/listening() pass re-discovers
                    # (never keep pinning a dead or foreign-profile dashboard).
                    if self._api.port == port:
                        self._api.drop_port_cache(port)
                    logger.debug("[hermes_bridge] local ws connect :%d failed: %s", port, exc)
                    continue
            if not saw_dashboard:
                raise _RpcError("offline")
            raise _RpcError("bots_unavailable") from last_exc

    async def _local_rpc(
        self,
        method: str,
        params: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> Any:
        """One JSON-RPC call on the local door, demultiplexed by request id."""
        await self._ensure_local_ws()
        ws = getattr(self, "_local_ws", None)
        if ws is None:
            raise _RpcError("bots_unavailable")
        reader = getattr(self, "_local_ws_reader", None)
        if reader is None or reader.done():
            self._local_ws_reader = None
            self._start_local_ws_reader(ws)
        pending = self._local_ws_pending_map()
        rid = getattr(self, "_local_ws_next_id", 1)
        self._local_ws_next_id = rid + 1
        req = json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}) + "\n"
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        pending[rid] = fut
        limit = timeout if timeout is not None else getattr(
            self, "_local_rpc_timeout_s", _LOCAL_RPC_TIMEOUT_S
        )

        async def _exchange() -> Any:
            await ws.send(req)
            return await fut

        try:
            return await asyncio.wait_for(_exchange(), timeout=limit)
        except asyncio.TimeoutError as exc:
            raise _RpcError("bots_unavailable") from exc
        except (_RpcError, _LocalRpcError):
            raise
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if getattr(self, "_local_ws", None) is ws:
                await self._close_local_ws()
            raise _RpcError("bots_unavailable") from exc
        finally:
            pending.pop(rid, None)
            if not fut.done():
                fut.cancel()

    async def _rpc_bots_list(self, p: Dict[str, Any]) -> Any:
        """Roster of bot-managed core-profiles on this laptop."""
        return await list_bots(self)

    async def _rpc_profiles_list(self, p: Dict[str, Any]) -> Any:
        try:
            snap = await fetch_profiles_snapshot(self, include_sessions=False)
            served = self._gateway_served_profiles()
            if not isinstance(served, (list, tuple, set)):
                raise RuntimeError("served profile snapshot unavailable")
            own = self._own_core_profile_name()
            profiles = []
            for row in snap.rows:
                name = row.get("name")
                if not isinstance(name, str) or not name:
                    continue
                try:
                    resolved = await self._resolve_core_profile(name, snap, served)
                except _RpcError:
                    continue
                # Own named profiles (e.g. standalone `e2e`) resolve to None like
                # `default`; still list them when this gateway serves them.
                if resolved is None and not (
                    self._core_profile_row_is_served(row, served)
                    and (row.get("is_default") or name == "default" or name == own)
                ):
                    continue
                if not self._core_profile_row_is_served(row, served):
                    continue
                profiles.append(
                    {
                        "name": name,
                        "display_name": row.get("display_name") or name,
                        "is_default": bool(row.get("is_default") or name == "default"),
                    }
                )
            profiles.sort(key=lambda row: (not row["is_default"], row["name"]))
            return {"available": True, "reason": None, "profiles": profiles}
        except Exception as exc:
            _warn_private_import_once("hermes_cli.gateway_multiplex_served.recorded_served_profiles", exc)
            return {"available": False, "reason": str(exc) or "profiles_unavailable", "profiles": []}

    async def _rpc_bots_capabilities(self, p: Dict[str, Any]) -> Any:
        """Report Bot actions supported by this bridge and local runtime."""
        if not bots_flag_enabled():
            return blocked_bot_capabilities("bots_disabled")
        try:
            await fetch_profiles_snapshot(self, include_sessions=False)
        except _RpcError as exc:
            return blocked_bot_capabilities(str(exc))
        subagents = await bot_subagents.ensure_capabilities(self)
        return {
            "stop": {"available": True, "reason": None},
            "activity": {"available": True, "reason": None},
            "notify": {"available": True, "reason": None},
            "subagents": subagents,
        }

    async def _rpc_bots_activity_snapshot(self, p: Dict[str, Any]) -> Any:
        """Read-only completed-turn cursors for Bot unread reconciliation (#80)."""
        return await bot_activity.activity_snapshot(self, p)

    async def _rpc_bots_notify_get(self, p: Dict[str, Any]) -> Any:
        """Laptop-scoped Bot completion notification preference (#81)."""
        require_bots_enabled()
        return await bot_notify.get_preference(self, p)

    async def _rpc_bots_notify_set(self, p: Dict[str, Any]) -> Any:
        """Enable/disable bounded Bot completion observation (#81)."""
        require_bots_enabled()
        return await bot_notify.set_preference(self, p)

    def _ensure_bot_notify_observer(self) -> None:
        """Start the completion observer when the Laptop opt-in is on."""
        state = bot_notify.load_state(self._profile_id)
        if not state.get("enabled"):
            return
        task = getattr(self, "_bot_notify_task", None)
        if task is not None and not task.done():
            return
        self._bot_notify_task = asyncio.ensure_future(bot_notify.poll_completions(self))

    def _stop_bot_notify_observer(self) -> None:
        task = getattr(self, "_bot_notify_task", None)
        if task is not None and not task.done():
            task.cancel()

    async def _rpc_bots_subagents_list(self, p: Dict[str, Any]) -> Any:
        return await bot_subagents.list_children(self, p)

    async def _rpc_bots_subagents_tail(self, p: Dict[str, Any]) -> Any:
        return await bot_subagents.tail_child(self, p)

    async def _rpc_bots_subagents_steer(self, p: Dict[str, Any]) -> Any:
        return await bot_subagents.steer_child(self, p)

    async def _rpc_bots_subagents_interrupt(self, p: Dict[str, Any]) -> Any:
        return await bot_subagents.interrupt_child(self, p)

    async def _rpc_rooms_capabilities(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.capabilities(self, p)

    async def _rpc_rooms_list(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.list_rooms(self, p)

    async def _rpc_rooms_create(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.create_room(self, p)

    async def _rpc_rooms_open(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.open_room(self, p)

    async def _rpc_rooms_send(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.send_message(self, p)

    async def _rpc_rooms_log(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.read_log(self, p)

    async def _rpc_rooms_stop(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.stop_room_work(self, p)

    async def _rpc_rooms_approve(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.approve_room(self, p)

    async def _rpc_rooms_context(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.context(self, p)

    async def _rpc_rooms_close(self, p: Dict[str, Any]) -> Any:
        return await bot_rooms.close_room(self, p)

    async def _rpc_bots_open(self, p: Dict[str, Any]) -> Any:
        return await bot_chats.open_chat(self, p)

    async def _rpc_bots_send(self, p: Dict[str, Any]) -> Any:
        return await bot_chats.send_message(self, p)

    async def _rpc_bots_stop(self, p: Dict[str, Any]) -> Any:
        return await bot_chats.stop_chat(self, p)

    async def _rpc_bots_close(self, p: Dict[str, Any]) -> Any:
        return await bot_chats.close_chat(self, p)

    async def _rpc_bots_history(self, p: Dict[str, Any]) -> Any:
        return await bot_chats.history(self, p)

    # ── Reaction-ack lifecycle (#45): 👀 → ✅/❌ ─────────────────────────
    #
    # Mirrors Hermes core's own relay-connector `react` op (gateway/relay/
    # adapter.py RelayAdapter._react/on_processing_start/on_processing_complete)
    # rather than the class-attribute opt-in flow BasePlatformAdapter offers
    # for native Discord-style adapters (_ACK_EMOJI/_add_reaction/
    # _remove_reaction) — this adapter is itself a relay connector, same
    # shape as that reference implementation, so overriding the hooks
    # directly is the more direct match.

    async def _react(self, message_id: Optional[str], emoji: str, *, remove: bool = False) -> bool:
        """Egress one `react` op; best-effort (False on any failure) — a
        reaction is cosmetic by contract and must never fail/delay a turn.
        Not durably enqueued (see _send_lifecycle_event's docstring for the
        contrast: those are content-free but ARE durable; these aren't even
        that — a phone offline when this fires simply never sees it, same as
        upstream's own `react` connector op)."""
        if not self._ws or not message_id or not self._supports("react"):
            return False
        try:
            payload = {
                "role": "react",
                "content": "",
                "msg_id": message_id,
                "emoji": emoji,
                "remove": remove,
            }
            session_id = self._message_session_id.get(message_id)
            if session_id:
                payload["session_id"] = session_id
            frame = seal(self._profile_id, "out", payload, self._psk)
            await self._ws.send(frame)
            return True
        except Exception as exc:  # noqa: BLE001 - reactions are cosmetic
            logger.debug("[hermes_bridge] react failed: %s", exc)
            return False

    async def on_processing_start(self, event: MessageEvent) -> None:
        """Add the 👀 in-progress reaction (op-gated; silent no-op otherwise)."""
        source = getattr(event, "source", None)
        thread_id = self._message_session_id.get(event.message_id) or getattr(source, "thread_id", None)
        if isinstance(thread_id, str) and thread_id:
            self._active_threads.add(thread_id)
        await self._react(event.message_id, "👀")

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        """Swap 👀 for ✅/❌ per outcome (op-gated; silent no-op otherwise).

        Remove-then-add rather than a bare replace — deterministic whether
        the phone treats a repeated emoji as a toggle. CANCELLED outcomes
        leave the message unreacted (no add call), matching the reference
        connector implementation exactly.
        """
        if not event.message_id:
            source = getattr(event, "source", None)
            thread_id = getattr(source, "thread_id", None)
            if isinstance(thread_id, str):
                self._active_threads.discard(thread_id)
            return
        source = getattr(event, "source", None)
        thread_id = self._message_session_id.get(event.message_id) or getattr(source, "thread_id", None)
        if isinstance(thread_id, str):
            self._active_threads.discard(thread_id)
        await self._react(event.message_id, "👀", remove=True)
        if outcome == ProcessingOutcome.SUCCESS:
            await self._react(event.message_id, "✅")
        elif outcome == ProcessingOutcome.FAILURE:
            await self._react(event.message_id, "❌")
        self._message_session_id.pop(event.message_id, None)

    async def _send_lifecycle_event(
        self, event_type: str, data: Optional[Dict[str, Any]] = None
    ) -> None:
        """POST a signed, content-free lifecycle event to relay
        /api/relay/events (#44) — relay maps event_type -> push category and
        publishes a GENERIC template to hermes:<id>:notify. Replaces the old
        _send_push_notification -> /api/notify, which (a) accepted ANY hb_
        key for the profile including the mobile app's own, and (b) had
        every call site embed real content (memory/skill summaries, run
        descriptions) straight into the push body — a plaintext leak on a
        wire that's otherwise end-to-end sealed. `data` here must stay
        structural routing metadata only (screen/tab/run_id), never free
        text; the relay owns the human-readable template
        (lib/relay-events.ts), not this adapter.

        Signed with HMAC-SHA256 keyed on the profile's existing hb_ api_key
        (already held as self._api_key, already used as this adapter's
        Bearer token elsewhere) — no new secret, and never the E2E PSK
        (the relay must never hold that). `ts` is an absolute epoch-ms
        stamped fresh at send time, checked against a skew window on the
        relay side, same absolute-not-relative reasoning as #42's prompt
        expires_at.
        """
        relay_http = self._relay_url.replace("ws://", "http://").replace("wss://", "https://")
        url = f"{relay_http}/api/relay/events"
        payload = json.dumps(
            {
                "profile_id": self._profile_id,
                "event_type": event_type,
                "ts": int(time.time() * 1000),
                "data": data or {},
            }
        ).encode()
        signature = "sha256=" + hmac.new(self._api_key.encode(), payload, hashlib.sha256).hexdigest()
        loop = asyncio.get_event_loop()
        try:
            def _post(u=url, b=payload, sig=signature):
                req = urllib.request.Request(
                    u,
                    method="POST",
                    data=b,
                    headers={
                        "Content-Type": "application/json",
                        "X-Hub-Signature-256": sig,
                        "Content-Length": str(len(b)),
                    },
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    resp.read()
            await loop.run_in_executor(None, _post)
        except Exception as exc:
            logger.warning("[hermes_bridge] lifecycle event failed: %s", exc)

    _APPROVAL_POLL_INTERVAL_S = 30

    async def _poll_pending_writes(self) -> None:
        """Push-notify on newly staged memory/skill writes (PRD_Features.md §2.7).

        Unlike run-scoped tool approvals (an ``approval.request`` event on the
        live /v1/runs SSE stream — see _stream_run_events), Hermes core has no
        event/callback when ``tools.write_approval.stage_write()`` runs — it's
        a synchronous file write with no notification hook, confirmed by
        reading tools/write_approval.py, tools/memory_tool.py and
        tools/skill_manager_tool.py. This matters most for background_review-
        origin writes (the self-improvement fork that runs after a turn with
        no live chat to reply into) — polling the pending dirs is the only way
        to surface those. Interval is a plain constant, not configurable: this
        is a small file-glob check, cheap enough to just always run.

        ``seeded`` guards against a startup false-positive burst: until the
        first successful read of both pending dirs, a tick only *establishes*
        the baseline (adds ids to ``seen``) rather than firing pushes for
        them — otherwise a transient failure on the real startup seed would
        leave ``seen`` empty, and the next successful tick would treat every
        already-pending write as "new" and fire a push per item.
        """
        seen: set = set()
        seeded = False

        while self._should_run:
            try:
                self._prune_expired_prompts()
                from tools import write_approval as wa

                for subsystem in (wa.MEMORY, wa.SKILLS):
                    new_records = _diff_new_pending(wa.list_pending(subsystem), subsystem, seen)
                    if not seeded:
                        continue  # this tick only establishes the baseline
                    for rec in new_records:
                        label = "memory" if subsystem == wa.MEMORY else "skill"
                        asyncio.ensure_future(
                            self._send_lifecycle_event(
                                "write.staged",
                                data={"screen": "agent", "tab": "approvals", "subsystem": label},
                            )
                        )
                seeded = True
            except (ImportError, AttributeError) as exc:
                _warn_private_import_once("tools.write_approval", exc)
                return
            except Exception as exc:
                logger.warning("[hermes_bridge] pending-write poll failed: %s", exc)
            # Seed attempt failed — retry almost immediately rather than
            # waiting out a full interval with an unestablished baseline.
            await asyncio.sleep(self._APPROVAL_POLL_INTERVAL_S if seeded else 1)

    async def _upload_blob(self, sealed: bytes, mime: str) -> str:
        """POST sealed bytes to the relay's sealed-blob store
        (app/api/relay/blob+api.ts, PRD_Features.md §2.3). Raises on any
        failure — callers fall back to a text-only send()."""
        from urllib.parse import quote as _quote

        relay_http = self._relay_url.replace("ws://", "http://").replace("wss://", "https://")
        url = f"{relay_http}/api/relay/blob?profile_id={_quote(self._profile_id)}&mime={_quote(mime)}"
        loop = asyncio.get_event_loop()

        def _post(u=url, b=sealed, k=self._api_key):
            req = urllib.request.Request(
                u,
                method="POST",
                data=b,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Authorization": f"Bearer {k}",
                    "Content-Length": str(len(b)),
                },
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode())

        result = await loop.run_in_executor(None, _post)
        blob_id = result.get("blob_id") if isinstance(result, dict) else None
        if not blob_id:
            raise RuntimeError("blob upload response missing blob_id")
        return blob_id

    async def _download_blob(self, blob_id: str) -> Optional[bytes]:
        """GET + decrypt a sealed blob (app/api/relay/blob/[id]+api.ts,
        PRD_Features.md §2.3). None on any fetch/auth/decrypt failure —
        callers skip that one attachment rather than failing the whole
        message."""
        relay_http = self._relay_url.replace("ws://", "http://").replace("wss://", "https://")
        url = f"{relay_http}/api/relay/blob/{blob_id}"
        loop = asyncio.get_event_loop()

        def _get(u=url, k=self._api_key):
            req = urllib.request.Request(u, headers={"Authorization": f"Bearer {k}"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read()

        try:
            sealed = await loop.run_in_executor(None, _get)
        except Exception as exc:
            logger.warning("[hermes_bridge] blob download failed for %s: %s", blob_id, exc)
            return None
        return await asyncio.to_thread(open_blob, self._profile_id, sealed, self._psk)

    async def _download_attachments_to_media(
        self, attachments: List[Dict[str, Any]]
    ) -> Tuple[List[str], List[str]]:
        """Fetch + decrypt each inbound attachment blob and write it to a
        local cache file, returning (media_urls, media_types) — the same
        parallel-array contract MessageEvent expects and every other
        adapter's inbound media handling produces (see
        gateway/platforms/whatsapp_cloud.py's _download_media_to_cache). A
        blob that fails to fetch/decrypt is silently skipped — Hermes core
        still sees the message text, just without that one attachment.
        """
        media_urls: List[str] = []
        media_types: List[str] = []
        for att in attachments:
            blob_id = str(att.get("blob_id", "")).strip()
            if not blob_id:
                continue
            mime = str(att.get("mime") or "application/octet-stream")
            plaintext = await self._download_blob(blob_id)
            if plaintext is None:
                logger.warning("[hermes_bridge] failed to fetch/decrypt attachment blob %s", blob_id)
                continue
            # blob_id-prefixed filename avoids collisions between attachments
            # that share a display name (mirrors lib/attachments.ts's
            # writeAttachmentToCache on the mobile side). A label with no
            # suffix still gets one — Hermes rejects extensionless audio.
            filename = _inbound_attachment_filename(
                blob_id, att.get("name"), mime, plaintext
            )
            out_path = os.path.join(_INBOUND_MEDIA_DIR, filename)
            media_dir = _INBOUND_MEDIA_DIR

            def _write_attachment(path=out_path, directory=media_dir, data=plaintext):
                os.makedirs(directory, exist_ok=True)
                with open(path, "wb") as f:
                    f.write(data)

            try:
                await asyncio.to_thread(_write_attachment)
            except OSError as exc:
                logger.warning("[hermes_bridge] failed to write attachment to disk: %s", exc)
                continue
            media_urls.append(out_path)
            media_types.append(mime)
        return media_urls, media_types

    async def _enqueue_durable(
        self, msg_id: str, sealed_frame: str, category: Optional[str] = None
    ) -> bool:
        """POST to relay /api/relay/enqueue — persists the sealed frame so it
        survives the phone being offline/closed, and triggers a push.
        Mirrors _send_lifecycle_event's urllib+executor pattern.

        Returns whether the row landed. _deliver needs to tell the two cases
        apart: when the live WS send also failed, this is the only thing
        standing between the message and being lost, so it can no longer be
        swallowed as unconditionally best-effort.

        `category` (#50) rides this push instead of a second
        /api/relay/events POST; only "turn_complete" is honored relay-side."""
        relay_http = self._relay_url.replace("ws://", "http://").replace("wss://", "https://")
        url = f"{relay_http}/api/relay/enqueue"
        body: Dict[str, Any] = {"msg_id": msg_id, "sealed_frame": sealed_frame}
        if category:
            body["category"] = category
        payload = json.dumps(body).encode()
        loop = asyncio.get_event_loop()
        try:
            def _post(u=url, b=payload, k=self._api_key):
                req = urllib.request.Request(
                    u,
                    method="POST",
                    data=b,
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {k}",
                        "Content-Length": str(len(b)),
                    },
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    resp.read()
            await loop.run_in_executor(None, _post)
            return True
        except Exception as exc:
            logger.warning("[hermes_bridge] durable enqueue failed: %s", exc)
            return False

    async def _send_run_event(self, run_id: str, event_type: str, data: Any, done: bool) -> None:
        if not self._ws:
            return
        rpc_payload: Dict[str, Any] = {"id": run_id, "event": event_type, "data": data, "done": done}
        frame = seal(
            self._profile_id,
            "out",
            {"role": "run.event", "content": "", "rpc": rpc_payload},
            self._psk,
        )
        try:
            await self._ws.send(frame)
        except ConnectionClosed as exc:
            logger.warning("[hermes_bridge] run event send failed: %s", exc)

    def _approvals_cache(self) -> Dict[str, Dict[str, Any]]:
        """Lazy so tests constructed via __new__ (skipping __init__) still work."""
        cache = getattr(self, "_pending_approvals", None)
        if cache is None:
            self._pending_approvals = {}
            cache = self._pending_approvals
        return cache

    def _evict_approval(self, approval_id: str) -> None:
        self._approvals_cache().pop(approval_id, None)

    def _evict_approvals_for_run(self, run_id: str) -> None:
        cache = self._approvals_cache()
        for aid in [k for k, rec in cache.items() if rec.get("run_id") == run_id]:
            cache.pop(aid, None)

    def _cache_approval_request(self, run_id: str, event_data: Dict[str, Any]) -> str:
        """Insert a pending run-approval. Fires `approval.pending` exactly
        once per approval_id — a repeated SSE frame (or a later poll) is a no-op."""
        cache = self._approvals_cache()
        approval_id = _approval_id_from_event(run_id, event_data)
        if approval_id in cache:
            return approval_id
        message = (
            event_data.get("message")
            or event_data.get("description")
            or event_data.get("command")
            or "Approval required"
        )
        cache[approval_id] = {
            "id": approval_id,
            "run_id": run_id,
            "message": str(message),
            "timestamp": _approval_timestamp_ms(event_data),
            "command": event_data.get("command"),
            "choices": event_data.get("choices"),
        }
        asyncio.ensure_future(
            self._send_lifecycle_event(
                "approval.pending",
                data={
                    "screen": "agent",
                    "tab": "approvals",
                    "run_id": run_id,
                    "approval_id": approval_id,
                },
            )
        )
        return approval_id

    def _handle_run_sse_event(self, run_id: str, event_type: str, event_data: Any) -> None:
        """Watch one relayed run-SSE event for approval cache insert/evict.

        Called from `_stream_run_events` — the same subscription that
        already streams the run to the phone, so we do not open a second
        SSE connection per run.
        """
        payload = event_data if isinstance(event_data, dict) else {}
        if event_type == "approval.request":
            self._cache_approval_request(run_id, payload)
        elif event_type in _APPROVAL_RESOLVED_EVENTS:
            evict_id = str(
                payload.get("approval_id") or payload.get("id") or payload.get("request_id") or ""
            ).strip()
            if evict_id:
                self._evict_approval(evict_id)
            else:
                self._evict_approvals_for_run(run_id)
        elif event_type in _RUN_TERMINAL_EVENTS:
            self._evict_approvals_for_run(run_id)

    async def _stream_run_events(self, run_id: str) -> None:
        """Subscribe to Hermes SSE stream for run_id, relay events to mobile via :out."""
        loop = asyncio.get_event_loop()
        q: asyncio.Queue = asyncio.Queue()
        # Token is typically already cached by the preceding runs.start POST.
        # Resolve it before spawning the thread so the thread stays synchronous.
        probe_port = self._api.port or API_SERVER_PORT
        session_token = await self._api.token(probe_port)

        def _sse_thread(port: int) -> None:
            url = f"http://localhost:{port}/v1/runs/{run_id}/events"
            try:
                headers: Dict[str, str] = {"Accept": "text/event-stream"}
                if session_token:
                    headers[SESSION_HEADER] = session_token
                req = urllib.request.Request(url, headers=headers)
                with urllib.request.urlopen(req, timeout=300) as resp:
                    current: Dict[str, Any] = {}
                    for raw_line in resp:
                        line = raw_line.decode("utf-8").rstrip("\r\n")
                        if line.startswith("event:"):
                            current["event"] = line[6:].strip()
                        elif line.startswith("data:"):
                            ds = line[5:].strip()
                            try:
                                current["data"] = json.loads(ds)
                            except Exception:
                                current["data"] = ds
                        elif line == "" and current:
                            asyncio.run_coroutine_threadsafe(q.put(("event", current.copy())), loop)
                            current = {}
                asyncio.run_coroutine_threadsafe(q.put(("done", None)), loop)
            except Exception as exc:
                asyncio.run_coroutine_threadsafe(q.put(("error", str(exc))), loop)

        # Use cached working port; fall back to first default if none known yet.
        sse_port = self._api.port or API_SERVER_PORT
        t = threading.Thread(target=_sse_thread, args=(sse_port,), daemon=True)
        t.start()
        started = True

        if not started:
            await self._send_run_event(run_id, "run.error", {"message": "no hermes port reachable"}, done=True)
            self._active_run_tasks.pop(run_id, None)
            return

        try:
            while True:
                kind, data = await q.get()
                if kind == "done":
                    await self._send_run_event(run_id, "run.completed", {}, done=True)
                    asyncio.ensure_future(
                        self._send_lifecycle_event(
                            "run.completed",
                            data={"screen": "agent", "tab": "runs", "run_id": run_id},
                        )
                    )
                    break
                elif kind == "error":
                    await self._send_run_event(run_id, "run.error", {"message": str(data)}, done=True)
                    asyncio.ensure_future(
                        self._send_lifecycle_event(
                            "run.error",
                            data={"screen": "agent", "tab": "runs", "run_id": run_id},
                        )
                    )
                    break
                elif kind == "event":
                    event_data = data.get("data", {})
                    event_type = _run_sse_event_type(data)
                    is_terminal = event_type in _RUN_TERMINAL_EVENTS
                    self._handle_run_sse_event(run_id, event_type, event_data)
                    await self._send_run_event(run_id, event_type, event_data, done=is_terminal)
                    if is_terminal:
                        break
        except asyncio.CancelledError:
            await self._send_run_event(run_id, "run.stopped", {}, done=True)
        finally:
            self._evict_approvals_for_run(run_id)
            self._active_run_tasks.pop(run_id, None)

    async def _send_rpc_response(
        self,
        rpc_id: str,
        ok: bool,
        data: Any = None,
        error: Optional[str] = None,
    ) -> None:
        if not self._ws:
            logger.warning("[hermes_bridge] rpc response dropped — ws not connected")
            return
        rpc_payload: Dict[str, Any] = {"id": rpc_id, "ok": ok}
        if ok:
            rpc_payload["data"] = data
        else:
            rpc_payload["error"] = error
        frame = seal(
            self._profile_id,
            "out",
            {"role": "rpc.response", "content": "", "rpc": rpc_payload},
            self._psk,
        )
        # Synchronous RPC: tag the response with a plaintext correlation id so the
        # relay can match it to the waiting POST and return it in the HTTP body —
        # instead of broadcasting over the lossy :out stream. The sealed frame
        # (and PSK content) stay encrypted; only the opaque rpc id is exposed.
        envelope = json.dumps({"type": "rpc", "rpc_id": rpc_id, "frame": frame})
        try:
            await self._ws.send(envelope)
        except ConnectionClosed as exc:
            logger.warning("[hermes_bridge] rpc response send failed: %s", exc)


# ------------------------------------------------------------------
# Registration
# ------------------------------------------------------------------

def _check_requirements() -> bool:
    identity = _relay_identity()
    return bool(identity.relay_url and identity.profile_id)


def register(ctx) -> None:
    ctx.register_platform(
        name=PLATFORM_NAME,
        label="HermLink",
        adapter_factory=lambda config: HermesBridgeAdapter(config),
        check_fn=_check_requirements,
        required_env=["HERMES_BRIDGE_RELAY_URL", "HERMES_BRIDGE_PROFILE_ID"],
        install_hint="Not paired yet — run pair.py (see after-install.md)",
        emoji="📱",
        allowed_users_env="HERMES_BRIDGE_ALLOWED_USERS",
        allow_all_env="HERMES_BRIDGE_ALLOW_ALL",
        # Makes `deliver=hermes_bridge` a valid cron target and feeds
        # `deliver=origin`'s fallback (cron/scheduler.py resolves the chat id
        # from this env var). Without it Hermes also nags on the first message
        # that no home channel is set. pair.py writes it: the profile has
        # exactly one chat, and its id is the profile id.
        cron_deliver_env_var="HERMES_BRIDGE_HOME_CHANNEL",
    )
    # `/pair` in the CLI or a DM: the same invite pair.py mints, without leaving Hermes.
    register_pair_command(ctx)
