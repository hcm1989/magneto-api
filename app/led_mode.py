"""v1.116: read-only Sabretooth LED strip mode cache (memory only).

Pure parse and snapshot helpers plus the in-memory per-strip state. Zero I/O,
zero MQTT publish or subscribe. Payloads are validated as raw bytes: only the
exact unstripped values solid and christmas are accepted.
"""
from __future__ import annotations

import logging
import time

log = logging.getLogger("magneto_api.mqtt")

SCHEMA_VERSION = 1
STRIP_IDS: tuple[str, ...] = ("asteroid-m", "outdoor")
TOPIC_ASTEROID_M = "qe/asteroid-m/sabretooth/led/asteroid-m/mode/state"
TOPIC_OUTDOOR = "qe/asteroid-m/sabretooth/led/outdoor/mode/state"
BY_TOPIC: dict[str, str] = {
    TOPIC_ASTEROID_M: "asteroid-m",
    TOPIC_OUTDOOR: "outdoor",
}
MAX_PAYLOAD_LEN = 16
REJECT_WARN_INTERVAL_S = 60.0
WARN_SANITIZE_MAX = 16
TOP_KEYS: tuple[str, ...] = ("schema_version", "status", "status_link_down", "strips")
STRIP_KEYS: tuple[str, ...] = (
    "id",
    "mode",
    "last_seen_t",
    "age_s",
    "from_retained",
    "stale",
    "rejects",
)

_mode: dict[str, str] = {sid: "unknown" for sid in STRIP_IDS}
_last_seen_t: dict[str, float | None] = {sid: None for sid in STRIP_IDS}
_from_retained: dict[str, bool] = {sid: False for sid in STRIP_IDS}
_seen_since_connect: dict[str, bool] = {sid: False for sid in STRIP_IDS}
_rejects: dict[str, int] = {sid: 0 for sid in STRIP_IDS}
_reject_warn_mono: dict[str, float] = {}


def parse_mode(payload: bytes) -> str | None:
    """Accept only exact unstripped b"solid" or b"christmas". Never raises."""
    try:
        raw = bytes(payload)
    except Exception:
        return None
    if len(raw) > MAX_PAYLOAD_LEN:
        return None
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    if raw == b"solid":
        return "solid"
    if raw == b"christmas":
        return "christmas"
    return None


def _sanitize_warn(payload: bytes) -> str:
    try:
        text = bytes(payload).decode("utf-8", errors="replace")
    except Exception:
        text = ""
    cleaned = "".join(ch if 32 <= ord(ch) < 127 else "?" for ch in text)
    return cleaned[:WARN_SANITIZE_MAX]


def _note_reject(strip_id: str, payload: bytes) -> None:
    _rejects[strip_id] = int(_rejects.get(strip_id, 0)).__add__(1)
    now = time.monotonic()
    last = _reject_warn_mono.get(strip_id)
    if last is not None and now - last < REJECT_WARN_INTERVAL_S:
        return
    _reject_warn_mono[strip_id] = now
    log.warning(
        "ignore bad led %s mode payload: %s (count=%d)",
        strip_id,
        _sanitize_warn(payload),
        _rejects[strip_id],
    )


def ingest(topic: str, payload: bytes, *, retain: bool) -> bool:
    """Apply one mode/state payload. Invalid keeps the previous value and counts a reject."""
    strip_id = BY_TOPIC.get(topic)
    if strip_id is None:
        return False
    try:
        raw = bytes(payload)
    except Exception:
        raw = b""
    mode = parse_mode(raw)
    if mode is None:
        _note_reject(strip_id, raw)
        return False
    _mode[strip_id] = mode
    _last_seen_t[strip_id] = time.time()
    _from_retained[strip_id] = bool(retain)
    _seen_since_connect[strip_id] = True
    return True


def copy_state() -> dict[str, dict[str, object]]:
    """Copy of per-strip fields for a lock-consistent snapshot."""
    out: dict[str, dict[str, object]] = {}
    for sid in STRIP_IDS:
        out[sid] = {
            "mode": _mode[sid],
            "last_seen_t": _last_seen_t[sid],
            "from_retained": bool(_from_retained[sid]),
            "seen_since_connect": bool(_seen_since_connect[sid]),
            "rejects": int(_rejects[sid]),
        }
    return out


def mark_unseen() -> None:
    """After MQTT reconnect: last values stay, but strips are unverified."""
    for sid in STRIP_IDS:
        _seen_since_connect[sid] = False


def reset_for_tests() -> None:
    for sid in STRIP_IDS:
        _mode[sid] = "unknown"
        _last_seen_t[sid] = None
        _from_retained[sid] = False
        _seen_since_connect[sid] = False
        _rejects[sid] = 0
    _reject_warn_mono.clear()


def build_snapshot(
    status: str | None,
    status_link_down: bool,
    link_down_past_grace: bool,
    strips_state: dict[str, dict[str, object]],
    now: float,
) -> dict[str, object]:
    """Pure snapshot body. age_s is informational and never drives stale."""
    strips: list[dict[str, object]] = []
    for sid in STRIP_IDS:
        row = strips_state[sid]
        last = row["last_seen_t"]
        last_f = None if last is None else float(last)
        age = None if last_f is None else round(max(0.0, float(now) - last_f), 1)
        mode = str(row["mode"])
        seen = bool(row["seen_since_connect"])
        stale = (
            status != "online"
            or bool(link_down_past_grace)
            or (not seen)
            or mode == "unknown"
        )
        strips.append({
            "id": sid,
            "mode": mode,
            "last_seen_t": last_f,
            "age_s": age,
            "from_retained": bool(row["from_retained"]),
            "stale": stale,
            "rejects": int(row["rejects"]),
        })
    return {
        "schema_version": SCHEMA_VERSION,
        "status": status,
        "status_link_down": bool(status_link_down),
        "strips": strips,
    }
