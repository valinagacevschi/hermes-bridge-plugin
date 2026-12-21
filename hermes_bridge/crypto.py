"""
E2E message encryption for the HermLink relay.

Algorithm: XChaCha20-Poly1305 (IETF) via PyNaCl.
Wire format: base64( 0x01 || nonce(24) || ciphertext )
AAD: utf8(profile_id + "|" + direction)  — binds frame to channel and direction.
Plaintext: utf8(JSON({ role, content, ts }))  — ts = epoch ms for replay defense.

TypeScript counterpart: lib/crypto.ts (must match byte-for-byte).
"""

import base64
import json
import logging
import os
import time
from collections import deque
from typing import Optional

from nacl.bindings import (
    crypto_aead_xchacha20poly1305_ietf_encrypt,
    crypto_aead_xchacha20poly1305_ietf_decrypt,
    randombytes,
)

VERSION = b"\x01"
NONCE_BYTES = 24

# Replay-defense window in seconds (60 seconds).
REPLAY_WINDOW_S = 60.0

# LRU nonce-dedup cache — keeps the last 256 nonces to detect immediate replays.
MAX_NONCE_CACHE = 256
_nonce_cache: deque = deque(maxlen=MAX_NONCE_CACHE)

logger = logging.getLogger(__name__)


def _build_aad(profile_id: str, direction: str) -> bytes:
    return f"{profile_id}|{direction}".encode()


def seal(
    profile_id: str,
    direction: str,
    payload: dict,
    psk: bytes,
) -> str:
    """
    Encrypt a message payload for transmission over the relay.

    Args:
        profile_id: profile the message is scoped to
        direction:  "in" (mobile→laptop) or "out" (laptop→mobile)
        payload:    dict with at least "role" and "content"
        psk:        32-byte pre-shared key

    Returns:
        base64-encoded sealed frame (str)
    """
    nonce = randombytes(NONCE_BYTES)
    aad = _build_aad(profile_id, direction)
    ts = int(time.time() * 1000)  # epoch ms, same as JS Date.now()
    plaintext = json.dumps({**payload, "ts": ts}).encode()

    ct = crypto_aead_xchacha20poly1305_ietf_encrypt(
        message=plaintext,
        aad=aad,
        nonce=nonce,
        key=psk,
    )

    frame = VERSION + nonce + ct
    return base64.b64encode(frame).decode()


def open_frame(
    profile_id: str,
    direction: str,
    frame: str,
    psk: bytes,
    allow_stale: bool = False,
) -> Optional[dict]:
    """
    Decrypt a sealed frame received from the relay.

    Args:
        allow_stale: skip the replay-defense timestamp window. For the
            durable-queue catch-up path (#41) — frames replayed from
            `inbound_messages` can legitimately be older than 60s. The AEAD
            tag still guarantees authenticity + confidentiality; only
            freshness is relaxed, and nonce dedup stays mandatory either way.
            NOT a direct mirror of lib/crypto.ts's OpenOptions.allowStale: the
            TS side is set by the CLIENT's own code on a path it knows it's
            on (a REST catch-up call it made itself). This caller derives it
            from a relay-supplied, unauthenticated wire field (`seq` on a
            frame's plaintext envelope — the relay holds no PSK, so anything
            in that envelope is relay/MITM-controllable) — see adapter.py's
            _INBOUND_REPLAY_GRACE_S for how that's bounded rather than
            trusted unconditionally. Never set for the live phone->gateway
            path (there is no equivalent envelope field on that direction).

    Returns:
        Decrypted payload dict ({"role": ..., "content": ...}),
        or None if the frame is invalid, tampered, replayed, or expired.
    """
    try:
        raw = base64.b64decode(frame)
    except Exception:
        return None

    # Minimum: 1 (version) + 24 (nonce) + 16 (tag) = 41 bytes
    if len(raw) < 41 or raw[0:1] != VERSION:
        return None

    nonce = raw[1 : 1 + NONCE_BYTES]
    ct = raw[1 + NONCE_BYTES :]
    aad = _build_aad(profile_id, direction)

    try:
        plaintext = crypto_aead_xchacha20poly1305_ietf_decrypt(
            ciphertext=ct,
            aad=aad,
            nonce=nonce,
            key=psk,
        )
    except Exception:
        # Decryption failure (bad key, tampered, wrong direction/profile)
        logger.warning("[hermes_bridge] open_frame: AEAD decrypt failed (key/profile/direction)")
        return None

    try:
        parsed = json.loads(plaintext.decode())
    except Exception:
        return None

    # Replay defense: timestamp window
    ts = parsed.get("ts")
    if not isinstance(ts, (int, float)):
        return None
    age_s = abs(time.time() - ts / 1000.0)
    if not allow_stale and age_s > REPLAY_WINDOW_S:
        logger.warning("[hermes_bridge] open_frame: stale frame, age %.1fs", age_s)
        return None

    # Replay defense: nonce dedup
    if nonce in _nonce_cache:
        logger.warning("[hermes_bridge] open_frame: nonce replay")
        return None
    _nonce_cache.append(nonce)

    parsed.pop("ts", None)
    return parsed


def _build_blob_aad(profile_id: str) -> bytes:
    # Deliberately separate from _build_aad() above (no `direction`) — a
    # sealed blob must never be decryptable as a message frame or vice versa.
    return f"blob|{profile_id}".encode()


def seal_blob(profile_id: str, plaintext: bytes, psk: bytes) -> bytes:
    """
    Encrypt raw attachment bytes for the sealed-blob relay store
    (PRD_Features.md §2.3). Deliberately NOT built on seal()/open_frame()
    above: those wrap plaintext in JSON + a `ts` replay-window + a
    nonce-dedup cache, which fits live wire messages but actively breaks
    stored blobs — a blob may be fetched (and re-fetched) far more than 60s
    after it was sealed, and more than once. seal_blob/open_blob skip all of
    that: just raw bytes in, raw bytes out, authenticity from the AEAD tag
    alone.

    Returns raw sealed bytes: 0x01 || nonce(24) || ciphertext (callers handle
    their own transport encoding — see adapter.py's blob upload/download).
    """
    nonce = randombytes(NONCE_BYTES)
    aad = _build_blob_aad(profile_id)
    ct = crypto_aead_xchacha20poly1305_ietf_encrypt(
        message=plaintext,
        aad=aad,
        nonce=nonce,
        key=psk,
    )
    return VERSION + nonce + ct


def open_blob(profile_id: str, sealed: bytes, psk: bytes) -> Optional[bytes]:
    """
    Decrypt a sealed blob. Returns None if malformed, tampered, or the wrong
    key/profile — no replay/staleness check (see seal_blob doc comment).
    """
    if len(sealed) < 41 or sealed[0:1] != VERSION:
        return None

    nonce = sealed[1 : 1 + NONCE_BYTES]
    ct = sealed[1 + NONCE_BYTES :]
    aad = _build_blob_aad(profile_id)

    try:
        return crypto_aead_xchacha20poly1305_ietf_decrypt(
            ciphertext=ct,
            aad=aad,
            nonce=nonce,
            key=psk,
        )
    except Exception:
        return None


def load_psk(path: Optional[str] = None) -> bytes:
    """
    Load the 32-byte PSK from disk.

    Reads from the given path, or from the active Hermes home's psk file.
    Raises RuntimeError if the file is absent or the key is not 32 bytes.
    """
    if path is not None:
        psk_path = os.fspath(path)
    else:
        try:
            from hermes_constants import get_hermes_home

            hermes_home = get_hermes_home()
        except (ImportError, RuntimeError):
            hermes_home = os.environ.get("HERMES_HOME") or os.path.expanduser("~/.hermes")
        psk_path = os.path.join(os.fspath(hermes_home), "psk")
    try:
        with open(psk_path, "rb") as f:
            key = f.read()
    except OSError as exc:
        raise RuntimeError(
            f"[hermes_bridge] PSK not found at {psk_path}. "
            "Run 'hermes gateway pair' to generate one."
        ) from exc
    if len(key) != 32:
        raise RuntimeError(
            f"[hermes_bridge] PSK at {psk_path} must be 32 bytes, got {len(key)}."
        )
    return key
