"""v0.100 — load-shed DRY-RUN daily summary (today + yesterday, MAGNETO_TZ local days).

Pure bookkeeping over what the v0.98a engine already decided: counts the would_shed /
would_restore events it returns (total + per K), remembers the last would_shed, and books
seconds spent held per reason (Engine.held_reason, so flap_cap is covered too). Read-only:
no I/O, no network, no MQTT import. The caller (app.mqtt_cache events tick) passes wall and
monotonic time. Optional state.json key ``loadshed_summary`` (schema_version stays 1).

Rules (v1.00 paper, Helder ACCEPT):
- Held time = monotonic dt between ticks, capped at DT_CAP_S, booked to the reason that held
  at the previous tick; the wall interval is split at local midnight (DST-safe day keys).
- Restart / off / engine missing: nothing is booked for the gap (pause); boot ticks nothing.
- Wall jump (wall dt vs mono dt differ by > JUMP_SLOP_S): buckets reset, partial flag set.
- Only today and the calendar previous day are kept (lazy rollover on write and read).
"""
from __future__ import annotations

import logging
import math
import os
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from app import loadshed_config as cfg

log = logging.getLogger("magneto_api.loadshed_summary")

REASONS: tuple[str, ...] = (
    "no_table",
    "link_down",
    "sabretooth_offline",
    "mode_manual",
    "mode_unknown",
    "power_stale",
    "flap_cap",
)
DT_CAP_S = 10.0  # 2 x EVENTS_TICK_S (app/mqtt_cache.py EVENTS_TICK_S = 5.0)
JUMP_SLOP_S = 60.0
DEFAULT_TZ = "Europe/Lisbon"  # same default as app/energy_today.py
_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_days: dict[str, dict] = {}
_tz_name: str | None = None
_prev: tuple[float, float] | None = None  # (wall, mono) of the previous booked tick
_prev_reason: str | None = None
_partial = False


def reset_for_tests() -> None:
    global _days, _tz_name, _prev, _prev_reason, _partial
    _days = {}
    _tz_name = None
    _prev = None
    _prev_reason = None
    _partial = False


def tz_name() -> str:
    raw = os.environ.get("MAGNETO_TZ", "").strip()
    return raw or DEFAULT_TZ


def zone() -> ZoneInfo | None:
    try:
        return ZoneInfo(tz_name())
    except Exception:  # noqa: BLE001
        return None


def _bounds(tz: ZoneInfo, t: float) -> tuple[float, float, str]:
    """(start_epoch, next_start_epoch, day_iso) of the local day containing t."""
    local = datetime.fromtimestamp(t, tz=timezone.utc).astimezone(tz)
    start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    nxt = (start.replace(tzinfo=None) + timedelta(days=1)).replace(tzinfo=tz)
    return start.timestamp(), nxt.timestamp(), start.date().isoformat()


def _day_s(tz: ZoneInfo, day: str) -> int:
    y, m, d = (int(x) for x in day.split("-"))
    s = datetime(y, m, d, tzinfo=tz).timestamp()
    n = (datetime(y, m, d) + timedelta(days=1)).replace(tzinfo=tz).timestamp()
    return int(round(n - s))


def _prev_day(day: str) -> str:
    y, m, d = (int(x) for x in day.split("-"))
    return (datetime(y, m, d) - timedelta(days=1)).date().isoformat()


def _empty(tz: ZoneInfo, day: str) -> dict:
    return {
        "day_s": _day_s(tz, day),
        "covered_s": 0.0,
        "would_shed": {"total": 0, "by_k": {}},
        "would_restore": {"total": 0, "by_k": {}},
        "held_s": {r: 0.0 for r in REASONS},
        "last_would_shed": None,
    }


def _check_tz() -> ZoneInfo | None:
    global _days, _tz_name, _prev, _prev_reason
    tz = zone()
    if tz is None:
        return None
    if _tz_name != tz_name():
        _days = {}
        _prev = None
        _prev_reason = None
        _tz_name = tz_name()
    return tz


def _prune(tz: ZoneInfo, wall: float) -> str:
    today = _bounds(tz, wall)[2]
    keep = {today, _prev_day(today)}
    for d in [d for d in _days if d not in keep]:
        del _days[d]
    return today


def _bucket(tz: ZoneInfo, day: str) -> dict:
    b = _days.get(day)
    if b is None:
        b = _days[day] = _empty(tz, day)
    return b


def pause() -> None:
    """Engine off / missing: the next tick books nothing for the gap."""
    global _prev, _prev_reason
    _prev = None
    _prev_reason = None


def on_event(ev: dict, wall: float) -> None:
    st = ev.get("state")
    if st not in ("would_shed", "would_restore"):
        return
    k = ev.get("k")
    if not isinstance(k, str) or k not in cfg.K_KEYS:
        return
    tz = _check_tz()
    if tz is None:
        return
    _prune(tz, wall)
    b = _bucket(tz, _bounds(tz, wall)[2])
    c = b[st]
    c["total"] += 1
    c["by_k"][k] = c["by_k"].get(k, 0) + 1
    if st == "would_shed":
        w = ev.get("w")
        b["last_would_shed"] = {
            "k": k,
            "t": float(wall),
            "w": float(w) if isinstance(w, (int, float)) and not isinstance(w, bool) and math.isfinite(w) else None,
        }


def _book(tz: ZoneInfo, a: float, b: float, reason: str | None) -> None:
    """Book wall interval [a, b] (b - a <= DT_CAP_S) split at local midnight."""
    while b > a:
        start, nxt, day = _bounds(tz, a)
        end = min(b, nxt)
        part = end - a
        if part <= 0:
            break
        bk = _bucket(tz, day)
        bk["covered_s"] += part
        if reason in REASONS:
            bk["held_s"][reason] += part
        a = end


def on_tick(held_reason: str | None, wall: float, mono: float) -> None:
    """After each engine tick in dryrun. Books [prev, now] to the reason held at prev."""
    global _prev, _prev_reason, _partial, _days
    tz = _check_tz()
    if tz is None:
        return
    if _prev is not None:
        pw, pm = _prev
        dm = mono - pm
        dw = wall - pw
        if abs(dw - dm) > JUMP_SLOP_S:
            log.warning("loadshed summary: wall clock jumped %.0f s; counts reset", dw - dm)
            _days = {}
            _partial = True
        elif dm > 0:
            dt = min(dm, DT_CAP_S)
            _book(tz, wall - dt, wall, _prev_reason)
    _prune(tz, wall)
    _prev = (wall, mono)
    _prev_reason = held_reason if held_reason in REASONS else None


def _iso(tz: ZoneInfo, t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).astimezone(tz).isoformat(timespec="seconds")


def _day_out(tz: ZoneInfo, day: str, today: bool) -> dict:
    b = _days.get(day) or _empty(tz, day)
    lw = b["last_would_shed"]
    return {
        "day": day,
        "today": today,
        "day_s": b["day_s"],
        "covered_s": int(round(b["covered_s"])),
        "would_shed": {"total": b["would_shed"]["total"], "by_k": dict(sorted(b["would_shed"]["by_k"].items()))},
        "would_restore": {"total": b["would_restore"]["total"], "by_k": dict(sorted(b["would_restore"]["by_k"].items()))},
        "held_s": {r: int(round(b["held_s"][r])) for r in REASONS},
        "last_would_shed": None if lw is None else {"k": lw["k"], "t": lw["t"], "at": _iso(tz, lw["t"]), "w": lw["w"]},
    }


def snapshot(wall: float) -> dict | None:
    """None when the zone cannot be loaded (route answers 503). `wall` is read once by the caller."""
    tz = _check_tz()
    if tz is None:
        return None
    today = _prune(tz, wall)
    days = [_day_out(tz, today, True), _day_out(tz, _prev_day(today), False)]
    last = None
    for d in days:
        lw = d["last_would_shed"]
        if lw is not None and (last is None or lw["t"] > last["t"]):
            last = lw
    # v1.02: server time, appended after the v0.100 keys (those stay byte-identical). Raw values
    # from the same `wall` that picked the day keys above; never clamped (clients clamp).
    start = _bounds(tz, wall)[0]
    return {"tz": tz_name(), "days": days, "last_would_shed": last, "since_boot_partial": _partial,
            "now": _iso(tz, wall), "now_t": float(wall), "today_elapsed_s": int(round(wall - start))}


def export_for_persist() -> dict | None:
    if not _days or _tz_name is None:
        return None
    out = {}
    for day, b in _days.items():
        out[day] = {
            "covered_s": round(b["covered_s"], 1),
            "would_shed": {"total": b["would_shed"]["total"], "by_k": dict(b["would_shed"]["by_k"])},
            "would_restore": {"total": b["would_restore"]["total"], "by_k": dict(b["would_restore"]["by_k"])},
            "held_s": {r: round(b["held_s"][r], 1) for r in REASONS},
            "last_would_shed": None if b["last_would_shed"] is None else dict(b["last_would_shed"]),
        }
    return {"tz": _tz_name, "days": out}


def _nonneg_int(x: object) -> int:
    if isinstance(x, bool) or not isinstance(x, int) or x < 0:
        raise ValueError("int")
    return x


def _nonneg_num(x: object, cap: float) -> float:
    if isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x) or x < 0 or x > cap:
        raise ValueError("num")
    return float(x)


def _counts(x: object) -> dict:
    if not isinstance(x, dict) or set(x) != {"total", "by_k"} or not isinstance(x["by_k"], dict):
        raise ValueError("counts")
    by_k = {}
    for k, v in x["by_k"].items():
        if k not in cfg.K_KEYS:
            raise ValueError("k")
        by_k[k] = _nonneg_int(v)
    total = _nonneg_int(x["total"])
    if sum(by_k.values()) != total:
        raise ValueError("total")
    return {"total": total, "by_k": by_k}


def import_from_persist(data: object, wall: float) -> None:
    """Restore today/yesterday (same tz, valid shape). Any violation drops the section. Never raises."""
    global _days, _tz_name
    try:
        tz = zone()
        if tz is None:
            raise ValueError("zone")
        if not isinstance(data, dict) or data.get("tz") != tz_name() or not isinstance(data.get("days"), dict):
            raise ValueError("section")
        today = _bounds(tz, wall)[2]
        keep = {today, _prev_day(today)}
        days: dict[str, dict] = {}
        for day, raw in data["days"].items():
            if not isinstance(day, str) or not _DAY_RE.match(day) or not isinstance(raw, dict):
                raise ValueError("day")
            if day not in keep:
                continue  # older than yesterday or in the future: rolled over
            ds = _day_s(tz, day)
            b = _empty(tz, day)
            b["covered_s"] = _nonneg_num(raw.get("covered_s"), ds)
            b["would_shed"] = _counts(raw.get("would_shed"))
            b["would_restore"] = _counts(raw.get("would_restore"))
            held = raw.get("held_s")
            if not isinstance(held, dict) or not set(held) <= set(REASONS):
                raise ValueError("held")
            for r in REASONS:
                b["held_s"][r] = _nonneg_num(held.get(r, 0.0), ds)
            lw = raw.get("last_would_shed")
            if lw is not None:
                if not isinstance(lw, dict) or lw.get("k") not in cfg.K_KEYS:
                    raise ValueError("last")
                t = lw.get("t")
                if isinstance(t, bool) or not isinstance(t, (int, float)) or not math.isfinite(t) or _bounds(tz, float(t))[2] != day:
                    raise ValueError("last t")
                w = lw.get("w")
                if w is not None and (isinstance(w, bool) or not isinstance(w, (int, float)) or not math.isfinite(w)):
                    raise ValueError("last w")
                b["last_would_shed"] = {"k": lw["k"], "t": float(t), "w": None if w is None else float(w)}
            days[day] = b
    except (TypeError, ValueError, OverflowError, KeyError) as exc:
        log.warning("state: loadshed_summary section dropped (%s)", exc)
        return
    _days = days
    _tz_name = tz_name()
