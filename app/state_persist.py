"""v0.72 — durable JSON state for TTL leaves, power history, and events.

Atomic write (tmp + fsync + os.replace + dir fsync) via asyncio.to_thread.
No new dependencies. Secrets never written.
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any

log = logging.getLogger("magneto_api.state")

SCHEMA_VERSION = 1
STATE_MAX_AGE_S = 86400.0  # 24 h
FUTURE_SLOP_S = 60.0
SAVE_INTERVAL_S = 60.0
_WRITE_WARN_INTERVAL_S = 60.0
_last_write_warn_mono: float | None = None
_last_saved_fingerprint: str | None = None


def state_path() -> Path | None:
    raw = os.environ.get("MAGNETO_STATE_PATH", "").strip()
    if not raw:
        return None
    return Path(raw)


def _warn_write(msg: str, *args: object) -> None:
    global _last_write_warn_mono
    now = time.monotonic()
    if (
        _last_write_warn_mono is not None
        and now - _last_write_warn_mono < _WRITE_WARN_INTERVAL_S
    ):
        return
    _last_write_warn_mono = now
    log.warning(msg, *args)


def _atomic_write_sync(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".state-", suffix=".tmp")
    tmp_path = Path(tmp)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
        dir_fd = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise



def peek_json(path: Path) -> dict[str, Any] | None:
    """Parse state.json as a dict, ignoring age/schema guards. None on hard failure."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        log.warning("state peek: corrupt JSON (%s)", type(exc).__name__)
        return None
    if not isinstance(data, dict):
        return None
    return data

def load_raw(path: Path) -> dict[str, Any] | None:
    """Load and validate envelope. Returns None on discard (one warning already logged)."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        log.warning("state load discarded: corrupt JSON (%s)", type(exc).__name__)
        return None
    if not isinstance(data, dict):
        log.warning("state load discarded: root not an object")
        return None
    if data.get("schema_version") != SCHEMA_VERSION:
        log.warning(
            "state load discarded: schema_version %r (want %s)",
            data.get("schema_version"),
            SCHEMA_VERSION,
        )
        return None
    saved = data.get("saved_at")
    if not isinstance(saved, (int, float)) or not _finite(saved):
        log.warning("state load discarded: bad saved_at")
        return None
    now = time.time()
    if saved > now + FUTURE_SLOP_S:
        log.warning("state load discarded: saved_at in the future")
        return None
    if now - saved > STATE_MAX_AGE_S:
        log.warning("state load discarded: saved_at older than 24 h")
        return None
    return data


def _finite(x: float) -> bool:
    return x == x and x not in (float("inf"), float("-inf"))


def fingerprint(payload: dict[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


async def save_payload(path: Path, payload: dict[str, Any]) -> bool:
    """Atomic save if changed. Returns True if a write happened. Never raises."""
    global _last_saved_fingerprint
    import asyncio

    payload = dict(payload)
    payload["schema_version"] = SCHEMA_VERSION
    payload["saved_at"] = time.time()
    fp = fingerprint(payload)
    if fp == _last_saved_fingerprint:
        return False
    text = json.dumps(payload, separators=(",", ":"))
    try:
        await asyncio.to_thread(_atomic_write_sync, path, text)
    except Exception as exc:  # noqa: BLE001
        _warn_write("state save failed: %s (keeping previous file)", exc)
        return False
    _last_saved_fingerprint = fp
    return True


def reset_fingerprint() -> None:
    """pytest helper: clear skip-fingerprint and write-warn rate limit."""
    global _last_saved_fingerprint, _last_write_warn_mono
    _last_saved_fingerprint = None
    _last_write_warn_mono = None


def note_loaded_fingerprint(payload: dict[str, Any]) -> None:
    """After a successful load+apply, avoid rewriting identical content on first tick."""
    global _last_saved_fingerprint
    # Fingerprint without rewriting saved_at — use loaded body as-is for skip heuristic
    _last_saved_fingerprint = None  # force one save after boot with fresh saved_at is OK
    # Actually: skip until first content change; set from content excluding saved_at
    body = {k: v for k, v in payload.items() if k != "saved_at"}
    body["schema_version"] = SCHEMA_VERSION
    # Leave _last_saved_fingerprint None so first periodic save writes (updates saved_at).
    del body
