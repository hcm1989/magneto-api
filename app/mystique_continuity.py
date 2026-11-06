"""v1.58: Mystique power_w continuity (pure; no I/O, no asyncio, no MQTT).

Built only from the live power_w ring and mqtt down/up rows already held by
magneto-api. A disconnect means magneto-api did not receive a live power_w
within gap_threshold_s (MAGNETO_POWER_STALE_TTL_S, default 12). It is not a
Mystique reboot and not a Mystique link fact. ``source`` is
"magneto-api live receive of power_w".

Clock jumps (wall-clock history, same class of limit as /power/history): a large
forward jump that is not an api_gap is a disconnect; a backward jump that
disorders ``t`` is ignored by sorting.

Link grace (N1, paper §3.4 rule 9): an API link flap shorter than the 15 s
grace (DEFAULT_LINK_GRACE_S = 15) logs no mqtt ``down`` — ``_check_mqtt_grace``
appends only after the grace — so a 12–17 s receive gap can count as a
disconnect even when the broker only blipped. Not fixed this slice.

``_events`` is capped at 200. An ``up`` whose matching ``down`` was evicted is
rebuilt as ``[t_up - dur_s, t_up]`` (G2). An unmatched ``down`` with ``t < boot_t``
closes at ``boot_t`` and never runs on to ``as_of_t`` (G1); only an unmatched
``down`` with ``t >= boot_t`` while the API link is down stays open to ``as_of_t``.
"""
from __future__ import annotations

from datetime import datetime, timezone, tzinfo
import statistics

TOPIC = "qe/asteroid-m/mystique/power_w"
SOURCE = "magneto-api live receive of power_w"
SCHEMA_VERSION = 1
RING_CAP = 1800
HISTORY_WINDOW_S = 3600
DEFAULT_GAP_THRESHOLD_S = 12.0


def _r1(value: float) -> float:
    return round(float(value), 1)


def _iso(wall: float, tz: tzinfo | None) -> str:
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def mqtt_down_intervals(
    events: list[dict],
    *,
    boot_t: float,
    as_of_t: float,
    api_link_down: bool,
) -> list[tuple[float, float]]:
    """API-down intervals from mqtt down/up rows (paper §3.4 rule 3, G1 and G2).

    Each ``down`` is closed by the next later ``up``. An unmatched ``down`` with
    ``t < boot_t`` closes at ``boot_t``. An unmatched ``down`` with ``t >= boot_t``
    stays open to ``as_of_t`` only while the API link is down. An ``up`` with no
    matching ``down`` still in the capped view rebuilds ``[t_up - dur_s, t_up]``.
    """
    rows: list[tuple[float, dict]] = []
    for ev in events:
        if not isinstance(ev, dict):
            continue
        if ev.get("key") != "mqtt" or ev.get("state") not in ("down", "up"):
            continue
        try:
            t = float(ev["t"])
        except (KeyError, TypeError, ValueError):
            continue
        rows.append((t, ev))
    rows.sort(key=lambda item: item[0])
    intervals: list[tuple[float, float]] = []
    i = 0
    while i < len(rows):
        t, ev = rows[i]
        if ev["state"] == "down":
            j = i + 1
            while j < len(rows) and rows[j][1]["state"] != "up":
                j += 1
            if j < len(rows):
                intervals.append((t, rows[j][0]))
                i = j + 1
                continue
            # unmatched down — G1
            if t < boot_t:
                intervals.append((t, float(boot_t)))
            elif api_link_down:
                intervals.append((t, float(as_of_t)))
            i += 1
            continue
        # up with no prior unmatched down still in view — G2
        dur = ev.get("dur_s")
        if not isinstance(dur, bool) and isinstance(dur, (int, float)) and dur >= 0:
            intervals.append((t - float(dur), t))
        i += 1
    return intervals


def _is_api(t0: float, t1: float, boot_t: float, intervals: list[tuple[float, float]]) -> bool:
    """api_gap when ``boot_t`` is strictly inside, or the open interval overlaps an API-down."""
    if t0 < boot_t < t1:
        return True
    for a, b in intervals:
        if t0 < b and t1 > a:
            return True
    return False


def _assemble(
    samples: list[tuple[float, float]],
    events: list[dict] | None,
    *,
    as_of_t: float,
    window_s: int,
    gap_threshold_s: float,
    boot_t: float,
    boot_mono: float,
    now_mono: float,
    link_down_for_s: float | None,
    grace_s: float,
    tz: tzinfo | None,
    ring_len: int | None,
    ring_cap: int,
    history_window_s: int,
    topic: str,
) -> tuple[dict[str, object], list[dict[str, object]]] | None:
    as_of_t = float(as_of_t)
    window_s = int(window_s)
    boot_t = float(boot_t)
    threshold = float(gap_threshold_s)
    window_start = as_of_t - window_s
    kept = len(samples) if ring_len is None else int(ring_len)
    rows = sorted(
        ((float(t), float(w)) for t, w in samples if float(t) <= as_of_t),
        key=lambda item: item[0],
    )
    # Inclusive window, same cutoff as /power/history (t >= window_start). Empty → 503.
    if not any(t >= window_start for t, _ in rows):
        return None
    truncated = bool(kept == int(ring_cap) and rows[0][0] > window_start)
    coverage_start = rows[0][0] if truncated else window_start
    # Truncated ring: the oldest sample sits on coverage_start and is kept.
    # Otherwise samples on the window_start boundary are kept too (history uses >=).
    pts = [item for item in rows if item[0] >= coverage_start]
    if not pts:
        return None

    api_link_down = link_down_for_s is not None
    intervals = mqtt_down_intervals(
        list(events or []),
        boot_t=boot_t,
        as_of_t=as_of_t,
        api_link_down=api_link_down,
    )

    online_s = 0.0
    gap_s = 0.0
    api_gap_s = 0.0
    disconnects = 0
    api_gaps = 0
    session_lens: list[float] = []
    cur = 0.0
    open_sess = 0
    gaps: list[dict[str, object]] = []

    def add_gap(t0: float, t1: float, kind: str) -> None:
        gaps.append({"t0": t0, "t1": t1, "kind": kind, "dur_s": t1 - t0})

    if pts[0][0] > coverage_start and not truncated:
        t0, t1 = coverage_start, pts[0][0]
        dur = t1 - t0
        if _is_api(t0, t1, boot_t, intervals):
            api_gaps += 1
            api_gap_s += dur
            add_gap(t0, t1, "api_gap")
        else:
            gap_s += dur
            add_gap(t0, t1, "gap")
        cur = 0.0

    max_delta: float | None = None
    for (t0, _), (t1, _) in zip(pts, pts[1:]):
        d = t1 - t0
        if max_delta is None or d > max_delta:
            max_delta = d
        if d <= threshold:
            online_s += d
            cur += d
            continue
        if _is_api(t0, t1, boot_t, intervals):
            api_gaps += 1
            api_gap_s += d
            cur = 0.0
            add_gap(t0, t1, "api_gap")
            continue
        disconnects += 1
        gap_s += d
        if cur > 0:
            session_lens.append(cur)
        cur = 0.0
        add_gap(t0, t1, "disconnect")

    last_t = pts[-1][0]
    tail = as_of_t - last_t
    if tail < 0:
        tail = 0.0
    if tail <= threshold:
        if tail > 0:
            online_s += tail
            cur += tail
        open_sess = 1
    elif _is_api(last_t, as_of_t, boot_t, intervals):
        api_gaps += 1
        api_gap_s += tail
        open_sess = 0
        cur = 0.0
        add_gap(last_t, as_of_t, "api_gap")
    else:
        gap_s += tail
        open_sess = 0
        cur = 0.0
        add_gap(last_t, as_of_t, "gap")

    covered = as_of_t - coverage_start
    if session_lens:
        sessions: dict[str, object] = {
            "complete": len(session_lens),
            "open": open_sess,
            "last_s": _r1(session_lens[-1]),
            "min_s": _r1(min(session_lens)),
            "median_s": _r1(statistics.median(session_lens)),
            "max_s": _r1(max(session_lens)),
        }
    else:
        sessions = {
            "complete": 0,
            "open": open_sess,
            "last_s": None,
            "min_s": None,
            "median_s": None,
            "max_s": None,
        }
    body: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "topic": topic,
        "as_of": _iso(as_of_t, tz),
        "as_of_t": as_of_t,
        "gap_threshold_s": _r1(threshold),
        "counter": {
            "boot_t": round(boot_t, 3),
            "start": _iso(boot_t, tz),
            "uptime_s": _r1(max(0.0, float(now_mono) - float(boot_mono))),
            "memory_only": True,
            "reset_on_restart": True,
        },
        "api_mqtt": {
            "link": "down" if api_link_down else "up",
            "down_for_s": None if link_down_for_s is None else _r1(link_down_for_s),
            "grace_s": float(grace_s),
        },
        "window": {
            "window_s": window_s,
            "coverage_start": coverage_start,
            "covered_s": _r1(covered),
            "complete": (not truncated) and (covered + 1e-9 >= window_s),
            "samples": len(pts),
            "online_s": _r1(online_s),
            "gap_s": _r1(gap_s),
            "api_gaps": api_gaps,
            "api_gap_s": _r1(api_gap_s),
            "disconnects": disconnects,
            "sessions": sessions,
            "max_gap_s": None if len(pts) < 2 or max_delta is None else _r1(max_delta),
        },
        "ring": {
            "cap": int(ring_cap),
            "kept": kept,
            "history_window_s": int(history_window_s),
            "truncated": truncated,
        },
    }
    return body, gaps


def build_continuity(
    samples: list[tuple[float, float]],
    events: list[dict] | None = None,
    *,
    as_of_t: float,
    window_s: int = HISTORY_WINDOW_S,
    gap_threshold_s: float = DEFAULT_GAP_THRESHOLD_S,
    boot_t: float = 0.0,
    boot_mono: float = 0.0,
    now_mono: float = 0.0,
    link_down_for_s: float | None = None,
    grace_s: float = 15.0,
    tz: tzinfo | None = None,
    ring_len: int | None = None,
    ring_cap: int = RING_CAP,
    history_window_s: int = HISTORY_WINDOW_S,
    topic: str = TOPIC,
) -> dict[str, object] | None:
    """Continuity body, or None when no power_w sample falls inside the window."""
    built = _assemble(
        samples,
        events,
        as_of_t=as_of_t,
        window_s=window_s,
        gap_threshold_s=gap_threshold_s,
        boot_t=boot_t,
        boot_mono=boot_mono,
        now_mono=now_mono,
        link_down_for_s=link_down_for_s,
        grace_s=grace_s,
        tz=tz,
        ring_len=ring_len,
        ring_cap=ring_cap,
        history_window_s=history_window_s,
        topic=topic,
    )
    return None if built is None else built[0]


def continuity_gaps(
    samples: list[tuple[float, float]],
    events: list[dict] | None = None,
    *,
    as_of_t: float,
    window_s: int = HISTORY_WINDOW_S,
    gap_threshold_s: float = DEFAULT_GAP_THRESHOLD_S,
    boot_t: float = 0.0,
    boot_mono: float = 0.0,
    now_mono: float = 0.0,
    link_down_for_s: float | None = None,
    grace_s: float = 15.0,
    tz: tzinfo | None = None,
    ring_len: int | None = None,
    ring_cap: int = RING_CAP,
    history_window_s: int = HISTORY_WINDOW_S,
    topic: str = TOPIC,
) -> list[dict[str, object]]:
    """Classified holes (api_gap / disconnect / gap) for the same inputs as ``build_continuity``.

    ``gap`` is leading or tail time counted in ``gap_s`` that is not a disconnect.
    """
    built = _assemble(
        samples,
        events,
        as_of_t=as_of_t,
        window_s=window_s,
        gap_threshold_s=gap_threshold_s,
        boot_t=boot_t,
        boot_mono=boot_mono,
        now_mono=now_mono,
        link_down_for_s=link_down_for_s,
        grace_s=grace_s,
        tz=tz,
        ring_len=ring_len,
        ring_cap=ring_cap,
        history_window_s=history_window_s,
        topic=topic,
    )
    return [] if built is None else built[1]
