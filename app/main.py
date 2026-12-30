"""Magneto FastAPI gateway — Mystique power/V/A/Hz/kWh + Sabretooth status/DHT + Sentinel hello/d1–d9/kb/k1–k9/id1 + Apocalypse status.

Architecture: asteroid-m@ceabf2b (clients → FastAPI → HA/MQTT).
v0.11: GET /health; GET /telemetry/mystique/power from retained MQTT power_w.
v0.16: GET /telemetry/sabretooth/status; GET /telemetry/sabretooth/dht
       (cites 3141b0b status, a9bf6e1 DHT; freeze context 44702c4).
v0.19: GET /telemetry/sabretooth/sentinel/{door,manual,auto,cmd-230v}
       (existing MQTT leaves @ asteroid-m@44702c4; keep v0.16).
v0.23: GET /telemetry/apocalypse/status from qe/apocalypse/status
       (frozen @ asteroid-m@6eed42b; published by apocalypse@35bb688; keep v0.16/v0.19).
v0.26: GET /telemetry/mystique/{voltage,current,frequency,energy} from retained
       voltage_v / current_a / frequency_hz / energy_wh (Mystique v0.7 freeze
       asteroid-m@08b1675; energy_wh scale amend d54092c). energy_kwh = round(Wh/1000, 3).
v0.29: GET /telemetry/sabretooth/sentinel/{d1,d2,d3,d4} from existing Sentinel leaves
       (frozen @ asteroid-m@44702c4; ON|OFF, same parse/503 as v0.19 manual/auto/cmd-230v).
v0.32: GET /telemetry/sabretooth/sentinel/{d5,d6,d7,kb} — same pattern as v0.29 d1–d4
       (frozen @ asteroid-m@44702c4; producer sabretooth@56c4e62 chip A P05/P06/P07/P04).
v0.35: GET /telemetry/sabretooth/sentinel/{d8,d9} — same pattern as v0.32 d5–d7
       (frozen @ asteroid-m@44702c4; PCF8575 chip A P17 = A15 = d8, P16 = A14 = d9;
       remap sabretooth#11 ac73420, door invert #12 9d4cfe3; producer sabretooth@56c4e62).
v0.38: GET /telemetry/sabretooth/sentinel/{k1,k2,k3,k4} — same pattern as kb / d5–d9
       (frozen @ asteroid-m@44702c4; PCF8575 chip A P15 = A13 = k1, P14 = A12 = k2,
       P13 = A11 = k3, P12 = A10 = k4, remapped by sabretooth#11 ac73420).
v0.41: GET /telemetry/sabretooth/sentinel/{k5,k6,k7,k8,k9,id1} — same pattern as kb / k1–k4
       (frozen @ asteroid-m@44702c4 L112 k1…k9 / L113 id1; PCF8575 chip A P11 = A9 = k5,
       P10 = A8 = k6; chip B 0x21 P18 = B0 = k7, P19 = B1 = k8, P20 = B2 = k9,
       P25 = B7 = id1; remapped by sabretooth#11 ac73420, silk docs 6556a1e).
v0.50: staleness TTL on the 6 periodic routes only (Mystique power/voltage/current/frequency/energy,
       Sabretooth DHT; ~10 s cadence per asteroid-m@44702c4 L41/L53/L71; v0.89: Mystique power_w
       now ~2 s, others ~10 s). Last live (retain=0) payload
       older than MAGNETO_STALE_TTL_S (default 30 s; <= 0 disables), or retained-only since (re)connect
       (v0.90: power_w uses MAGNETO_POWER_STALE_TTL_S, default 12 s, for the ~2 s cadence)
       → 504. Sentinel, status and /health unchanged.
v0.54: MQTT link-down marking on all 32 telemetry routes. Once the API's own MQTT session has been
       down longer than MAGNETO_LINK_GRACE_S (default 15 s; <= 0 disables = exact v0.50), cached values
       → 504 "<leaf> stale: mqtt link down N s (grace G s)". Order: 401 → 503 (empty) → link → v0.50 TTL.
       /health stays 200 "ok" and adds mqtt / mqtt_down_for_s (plain {"status":"ok"} when grace <= 0).
v0.70: GET /events — capped in-memory HEALTH transition log (mqtt link, leaf stale/fresh,
       sabretooth/apocalypse online|offline). No new MQTT topics. Sentinel excluded.
v0.72.1: power/history now_w is null until first LIVE power_w after start.
v0.72: optional MAGNETO_STATE_PATH JSON persistence for the six TTL leaves, power history,
       and events. Restored TTL leaves → 504 "{leaf} stale: restored, last update N s ago"
       (never 200, never fake _live_at). Load before MQTT connect. See README.
v0.98a: GET /loadshed/dryrun — DRY-RUN "would shed" status (MAGNETO_LOADSHED off|dryrun,
       default off). Events under /events key "loadshed". ZERO command path: the MQTT
       client is SubscribeOnlyClient; nothing in magneto-api publishes.
v0.100: GET /loadshed/dryrun/summary — today + yesterday (MAGNETO_TZ local days, DST-safe):
       would_shed / would_restore counts (total + per K), last would_shed, seconds held per
       reason. Optional state.json key loadshed_summary. /loadshed/dryrun body unchanged.
v1.13: GET /telemetry/mystique/snapshot — Mystique's five leaves in one lock-consistent read
       (null + link_down / stale[leaf] = the single route's 504 detail). No new topics.
v1.44: GET /telemetry/sabretooth/link-health — read-only Sabretooth link health (memory only).
v1.50: GET /telemetry/leaves/age and GET /telemetry/sabretooth/dht/stats — read-only, memory only.
v1.61: GET /telemetry/mystique/power/stats — read-only stats over the existing power_w ring.
v1.64: GET /telemetry/mystique/energy/months — calendar-month kWh from midnight energy_wh snapshots.
v1.80: GET /state/persist — read-only saver counters for MAGNETO_STATE_PATH (memory only).
v1.83: GET /telemetry/mystique/energy/midnights — per-day Lisbon-midnight energy_wh readings (read-only).
v1.86: GET /telemetry/mystique/energy/months/cost — the /energy/months rows priced in EUR (read-only).
v1.89: GET /telemetry/mystique/energy/window — kWh between two local calendar dates from the midnight snapshots (read-only).
v1.95: GET /telemetry/mystique/energy/weeks — ISO-8601 calendar-week kWh from the midnight snapshots (read-only).
v1.98: GET /telemetry/mystique/energy/weeks/cost — the /energy/weeks rows priced in EUR (read-only).
v1.101: GET /telemetry/mystique/energy/window/cost — the /energy/window body priced in EUR (read-only).
v1.104: GET /telemetry/mystique/energy/daily — per-day kWh from the midnight snapshots (read-only).
v1.107: GET /telemetry/mystique/energy/daily/cost — the /energy/daily rows priced in EUR (read-only).
v1.110: GET /telemetry/sabretooth/dht/history — read-only DHT ring samples (memory only).
v1.116: GET /telemetry/sabretooth/led/mode — read-only Sabretooth LED strip modes (memory only).
v1.119: GET /telemetry/sabretooth/link-health/transitions — read-only Sabretooth link-health transitions (memory only).
v1.122: GET /telemetry/mystique/power/continuity/gaps — read-only classified Mystique power_w holes (memory only).
v1.125: GET /telemetry/sabretooth/dht/continuity — read-only Sabretooth DHT receive gaps (memory only).
v1.128: GET /telemetry/mystique/energy/hours/cost — the /energy/hours body priced in EUR (read-only).
v1.131: GET /loadshed/dryrun/table — read-only loaded DRY-RUN priority table.
"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Request, Depends, FastAPI, HTTPException, Query, status
from fastapi.responses import JSONResponse

from app.auth import require_bearer_token, require_control_token
from app.mqtt_cache import (
    CURRENT_TOPIC,
    DHT_HUM_TOPIC,
    DHT_TEMP_TOPIC,
    ENERGY_TOPIC,
    FREQUENCY_TOPIC,
    POWER_TOPIC,
    VOLTAGE_TOPIC,
    get_last_apocalypse_status,
    get_last_current_a,
    get_last_dht,
    get_last_energy_wh,
    get_last_frequency_hz,
    get_last_power_w,
    get_power_history_snapshot,
    POWER_HISTORY_WINDOW_S,
    get_last_sabretooth_status,
    get_last_sentinel_auto,
    get_last_sentinel_cmd_230v,
    get_last_sentinel_d1,
    get_last_sentinel_d2,
    get_last_sentinel_d3,
    get_last_sentinel_d4,
    get_last_sentinel_d5,
    get_last_sentinel_d6,
    get_last_sentinel_d7,
    get_last_sentinel_d8,
    get_last_sentinel_d9,
    get_last_sentinel_door,
    get_last_sentinel_kb,
    get_last_sentinel_k1,
    get_last_sentinel_k2,
    get_last_sentinel_k3,
    get_last_sentinel_k4,
    get_last_sentinel_k5,
    get_last_sentinel_k6,
    get_last_sentinel_k7,
    get_last_sentinel_k8,
    get_last_sentinel_k9,
    get_last_sentinel_id1,
    get_last_sentinel_manual,
    get_last_voltage_v,
    events_worker,
    fresh_detail,
    link_detail,
    get_events_snapshot,
    get_loadshed_snapshot,
    get_loadshed_summary,
    link_down_for_s,
    link_grace_s,
    live_age_s,
    load_state_at_boot,
    mqtt_worker,
    state_worker,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("magneto_api")

_stop = asyncio.Event()
_task: asyncio.Task | None = None


_events_task: asyncio.Task | None = None


_state_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _task, _events_task, _state_task
    _stop.clear()
    # v0.72: load durable state BEFORE the MQTT worker's first connect
    load_state_at_boot()
    import os as _os
    if _os.environ.get("MAGNETO_TEST_FAST"):
        # Unit tests: no reconnect loop / no 60s saver (inject helpers drive state).
        _task = _events_task = _state_task = None
    else:
        _task = asyncio.create_task(mqtt_worker(_stop), name="mqtt_worker")
        _events_task = asyncio.create_task(events_worker(_stop), name="events_worker")
        _state_task = asyncio.create_task(state_worker(_stop), name="state_worker")
    log.info("magneto-api started")
    yield
    _stop.set()
    try:
        from app.mqtt_cache import save_state_now_sync
        save_state_now_sync()
    except Exception as exc:  # noqa: BLE001
        log.warning("final state save failed: %s", exc)
    tasks = [t for t in (_task, _events_task, _state_task) if t is not None]
    for t in tasks:
        t.cancel()
    if tasks:
        await asyncio.wait(tasks, timeout=2.0)
    log.info("magneto-api stopped")


def _require_fresh(leaf: str, *topics: str) -> None:
    """v0.50/v0.72: periodic leaves — 504 when not live-fresh (restored / retain / TTL).

    v0.90: per-leaf TTL (power_w MAGNETO_POWER_STALE_TTL_S, default 12 s).
    v1.13: the rule lives in mqtt_cache.fresh_detail (shared with the Mystique snapshot).
    """
    detail = fresh_detail(leaf, *topics)
    if detail is not None:
        raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail=detail)


def _require_link(leaf: str) -> None:
    """v0.54: every telemetry leaf — 504 once the MQTT link has been down longer than the grace."""
    detail = link_detail(leaf)
    if detail is not None:
        raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail=detail)


app = FastAPI(title="magneto-api", version="0.138.0", lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)


@app.get("/health")
async def health() -> dict[str, object]:
    if link_grace_s() <= 0:
        return {"status": "ok"}
    down = link_down_for_s()
    return {
        "status": "ok",
        "mqtt": "up" if down is None else "down",
        "mqtt_down_for_s": None if down is None else round(down),
    }


@app.get("/openapi.json", include_in_schema=False)
async def openapi_json(_: None = Depends(require_bearer_token)) -> JSONResponse:
    """v1.43: the schema behind the API bearer token; /docs, /redoc, /docs/oauth2-redirect are off (404)."""
    return JSONResponse(app.openapi())


@app.get("/telemetry/mystique/power")
async def mystique_power(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_power_w()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w yet",
        )
    _require_link("power_w")
    _require_fresh("power_w", POWER_TOPIC)
    return {"power_w": value}


@app.get("/telemetry/mystique/power/peak")
async def mystique_power_peak(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.91: today's (MAGNETO_TZ local day) peak live power_w and when it happened.

    401 → 503 no power peak today yet. No 504 link/TTL: past data stays valid in outages.
    Live, finite, 0..PEAK_MAX_W samples only; first power_w after each link-up skipped.
    """
    from app import power_peak as pp

    body = pp.snapshot()
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power peak today yet",
        )
    return body


@app.get("/telemetry/mystique/power/history")
async def mystique_power_history(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.69: bounded live power_w samples (no 504 link/TTL — past data during outages)."""
    samples = await get_power_history_snapshot()
    if not samples:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w history yet",
        )
    ws = [w for _, w in samples]
    # v0.72.1: now_w null until first LIVE (retain=0) power_w after process start
    now_w = None if live_age_s(POWER_TOPIC) is None else ws[-1]
    return {
        "window_s": int(POWER_HISTORY_WINDOW_S),
        "samples": [[t, w] for t, w in samples],
        "min_w": min(ws),
        "max_w": max(ws),
        "now_w": now_w,
    }


@app.get("/telemetry/mystique/power/continuity")
async def mystique_power_continuity(
    window_s: int = Query(default=int(POWER_HISTORY_WINDOW_S), ge=60, le=3600),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.58: read-only Mystique power_w continuity from the live receive ring.

    Same bearer as the other telemetry routes (401 without). ``window_s`` default 3600,
    range 60–3600. 503 ``no power_w history yet`` when no sample falls in the window
    (same detail as /power/history). No 504: past samples stay valid during outages.
    A disconnect is "magneto-api did not receive a live power_w" within the power stale
    TTL, not a Mystique reboot or link fact.
    """
    from app.mqtt_cache import get_mystique_continuity_snapshot

    body = await get_mystique_continuity_snapshot(window_s)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w history yet",
        )
    return body


@app.get("/telemetry/mystique/power/continuity/gaps")
async def mystique_power_continuity_gaps(
    window_s: int = Query(default=int(POWER_HISTORY_WINDOW_S), ge=60, le=3600),
    limit: int = Query(default=200, ge=1, le=500),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.122: read-only classified Mystique power_w holes from the live receive ring.

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 3600, range 60-3600. ``limit`` default 200, range 1-500.
    503 ``no power_w history yet`` when no sample falls in the window (same detail
    as /power/continuity). No 504: past samples stay valid during outages. GET only.
    Does not prune or mutate the ring. Classification is the frozen v1.58 assembler.
    """
    from app.mystique_continuity_gaps import get_mystique_continuity_gaps_snapshot

    body = await get_mystique_continuity_gaps_snapshot(window_s, limit)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w history yet",
        )
    return body


@app.get("/telemetry/mystique/power/stats")
async def mystique_power_stats(
    window_s: int = Query(default=int(POWER_HISTORY_WINDOW_S), ge=60, le=3600),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.61: read-only Mystique power_w stats from the existing ring (live and restored).

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 3600, range 60–3600. 503 ``no power_w history yet`` when no
    sample falls in the closed window (same detail as /power/history). No 504: past
    samples stay valid during outages. GET only.
    """
    from app.mqtt_cache import get_mystique_power_stats_snapshot

    body = await get_mystique_power_stats_snapshot(window_s)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no power_w history yet",
        )
    return body


@app.get("/telemetry/mystique/power/recent")
async def mystique_power_recent(
    window_s: int = Query(default=90, ge=10, le=3600),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.21: /telemetry/mystique/snapshot + the last ``window_s`` s of /power/history in one read-only, lock-consistent read.

    Same bearer token (401 without). Always 200 when authorized. ``snapshot`` = the /snapshot body;
    ``history`` = the /power/history body trimmed to t >= last_t - window_s (min/max over the tail), or null with
    unavailable["history"] = that route's 503 detail. Query ``window_s`` default 90, range 10–3600 (422 outside). GET only.
    """
    from app.mqtt_cache import get_mystique_power_recent

    return await get_mystique_power_recent(window_s)


@app.get("/events")
async def events(
    limit: int = Query(default=200, ge=1, le=200),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.70: capped HEALTH transition log (newest first). No 504."""
    boot_t, items = await get_events_snapshot(limit)
    if not items:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no events yet",
        )
    return {"boot_t": boot_t, "events": items}

@app.get("/state/persist")
async def state_persist_stats(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.80: read-only MAGNETO_STATE_PATH saver counters (memory only, reset on restart).

    Same bearer token as every GET (401 without). Always 200 when authorized. Observes the
    60 s saver; changes nothing. Never returns the path, env values or error messages.
    """
    from app.state_persist import saver_stats

    return saver_stats()


@app.get("/loadshed/dryrun")
async def loadshed_dryrun(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v0.98a: read-only DRY-RUN load-shed status. GET only; no command path exists."""
    return await get_loadshed_snapshot()


@app.get("/loadshed/dryrun/summary")
async def loadshed_dryrun_summary(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v0.100: read-only DRY-RUN daily summary. GET only; no command path exists."""
    body = await get_loadshed_summary()
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    return body


@app.get("/loadshed/dryrun/table")
async def loadshed_dryrun_table(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.131: read-only DRY-RUN priority table (loaded Engine.table). GET only; no command path exists."""
    from app.loadshed_dryrun_table import get_loadshed_dryrun_table

    return await get_loadshed_dryrun_table()


@app.get("/loadshed/dryrun/active")
async def loadshed_dryrun_active(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.137: read-only DRY-RUN active would-shed set. GET only; no command path exists."""
    from app.loadshed_active import get_loadshed_active_snapshot

    return await get_loadshed_active_snapshot()


@app.get("/loadshed/dryrun/trigger")
async def loadshed_dryrun_trigger(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.143: read-only DRY-RUN trigger progress and flap-cap window. GET only; no command path exists."""
    from app.loadshed_trigger import get_loadshed_trigger_snapshot

    return await get_loadshed_trigger_snapshot()


@app.get("/telemetry/mystique/voltage")
async def mystique_voltage(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_voltage_v()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no voltage_v yet",
        )
    _require_link("voltage_v")
    _require_fresh("voltage_v", VOLTAGE_TOPIC)
    return {"voltage_v": value}


@app.get("/telemetry/mystique/current")
async def mystique_current(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_current_a()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no current_a yet",
        )
    _require_link("current_a")
    _require_fresh("current_a", CURRENT_TOPIC)
    return {"current_a": value}


@app.get("/telemetry/mystique/frequency")
async def mystique_frequency(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_frequency_hz()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no frequency_hz yet",
        )
    _require_link("frequency_hz")
    _require_fresh("frequency_hz", FREQUENCY_TOPIC)
    return {"frequency_hz": value}


@app.get("/telemetry/mystique/energy")
async def mystique_energy(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    return {"energy_kwh": round(value / 1000, 3), "energy_wh": value}


@app.get("/telemetry/mystique/energy/today")
async def mystique_energy_today(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.73/v0.79: today (+ yesterday) at 0.1 kWh from LIVE energy_wh baselines.

    Error order (same family as /energy): 401 → 503 no energy_wh yet →
    504 link / TTL / restored (energy_wh stale:…) → 503 no energy today yet.
    Stale/restored beats waiting (no-baseline).
    """
    from app import energy_today as et

    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    body = et.snapshot_today(value)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy today yet",
        )
    return body



@app.get("/telemetry/mystique/energy/hours")
async def mystique_energy_hours(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.80: kWh per Europe/Lisbon local hour (today + yesterday), accepted-live only.

    Error order (same family as /energy/today): 401 → 503 no energy_wh yet →
    504 link / TTL / restored → 503 no energy hours yet.
    """
    from app import energy_hours as eh

    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    body = eh.snapshot_hours(value)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy hours yet",
        )
    return body


@app.get("/telemetry/mystique/energy/hours/cost")
async def mystique_energy_hours_cost(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.128: the /energy/hours body priced in EUR at the locked EDP tariff
    (app/bill_check.py: 0.1638 EUR/kWh; standing charge not allocated per hour).

    Error order (same as /energy/hours): 401 → 503 no energy_wh yet →
    504 link / TTL / restored → 503 no energy hours yet.
    No query parameters. GET only.
    """
    from app.energy_hours_cost import get_energy_hours_cost_snapshot

    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    body = await get_energy_hours_cost_snapshot(value)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy hours yet",
        )
    return body


@app.get("/telemetry/mystique/energy/days")
async def mystique_energy_days(
    days: int = Query(default=7, ge=1, le=31),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.85: last N Lisbon calendar days of Wh/kWh (dense; sealed + live today).

    Error order (same family as /energy/today): 401 → 503 no energy_wh yet →
    504 link / TTL / restored → 503 no energy days yet.
    Query ``days`` default 7, range 1–31 (422 outside).
    """
    from app import energy_days as edays

    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    body = edays.snapshot_days(value, days)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy days yet",
        )
    return body


@app.get("/telemetry/mystique/energy/cost")
async def mystique_energy_cost(
    days: int = Query(default=7, ge=1, le=31),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.53: per-day and total EUR for the last N Lisbon days at the locked EDP tariff
    (app/bill_check.py: 0.1638 EUR/kWh + 0.2833 EUR/day; no VAT). Rows = /energy/days rows.

    Error order (same as /energy/days): 401 -> 503 no energy_wh yet -> 504 link / TTL / restored
    -> 503 no energy days yet. Query ``days`` default 7, range 1-31 (422 outside; 401 precedes 422).
    totals.total_eur is a lower bound whenever days_missing > 0 or days_partial > 0. GET only.
    """
    from app import energy_days as edays
    from app.energy_cost import build_cost

    value = get_last_energy_wh()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy_wh yet",
        )
    _require_link("energy_wh")
    _require_fresh("energy_wh", ENERGY_TOPIC)
    body = edays.snapshot_days(value, days)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy days yet",
        )
    return build_cost(body)

@app.get("/telemetry/mystique/energy/snapshot")
async def mystique_energy_snapshot(
    days: int = Query(default=7, ge=1, le=31),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.19: /energy/today + /energy/hours + /energy/days?days=N in one read-only, lock-consistent read.

    Same bearer token (401 without). Always 200 when authorized; per part the single route's outcome at
    the same instant: body, or unavailable[part] (503 detail), link_down (link 504), stale[part] (TTL 504).
    Query ``days`` default 7, range 1–31 (422 outside), as /energy/days. GET only.
    """
    from app.energy_snapshot import get_mystique_energy_snapshot

    return await get_mystique_energy_snapshot(days)


@app.get("/telemetry/mystique/energy/pending")
async def mystique_energy_pending(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.134: read-only confirm-before-accept pending energy candidate.

    Always 200 when authorized. Memory-only; never expires or mutates the candidate.
    No query parameters. GET only.
    """
    from app.energy_pending import get_energy_pending_snapshot

    return await get_energy_pending_snapshot()


@app.get("/telemetry/mystique/ingest")
async def mystique_ingest(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.82: read-only ingest health (nonfinite / absorb / coarse / rebaseline / live ages).

    Always 200 when authorized. Memory counters reset on process restart;
    fine_seen may remain true from persisted energy_day.
    """
    from app.mqtt_cache import get_ingest_health_snapshot

    return await get_ingest_health_snapshot()


@app.get("/telemetry/mystique/energy/bill-check")
async def mystique_energy_bill_check(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v0.75: compare stored midnight energy snapshots to Helder's bills.json.

    Errors: 401 → 503 no bills yet → 503 bills invalid. No 504 (file + snapshots only).
    """
    from app import bill_check as bc

    try:
        return bc.build_response()
    except FileNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no bills yet",
        ) from None
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="bills invalid",
        ) from None


@app.get("/telemetry/mystique/energy/daily/cost")
async def mystique_energy_daily_cost(
    days: int = Query(default=31, ge=1, le=399),
    _auth: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.107: the /energy/daily rows priced in EUR at the locked EDP tariff (bill_check.py:28-29, no VAT).

    Same bearer (401/500 before 422). ``days`` default 31, range 1-399 (422 outside). Oldest day first,
    ending today (pending). ok and partial days are priced; pending and unknown days have null EUR,
    never 0.00. 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504. GET only.
    """
    from app.energy_daily import build_daily
    from app.energy_daily_cost import build_daily_cost
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    snaps = get_snapshots()
    body = build_daily(snaps, now=now, tz=zone, days=days)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return build_daily_cost(body)


@app.get("/telemetry/mystique/energy/daily")
async def mystique_energy_daily(
    days: int = Query(default=31, ge=1, le=399),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.104: per-day kWh for the last N local calendar days from the midnight snapshots.

    Same bearer (401/500 before 422). ``days`` default 31, range 1-399 (422 outside). Oldest day first,
    ending today (pending). Each row is the /energy/window one-day body without snap_start/snap_end and
    without EUR. 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504. GET only.
    """
    from app.energy_daily import build_daily
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_daily(get_snapshots(), now=now, tz=zone, days=days)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return body


@app.get("/telemetry/mystique/energy/window/cost")
async def mystique_window_cost(
    start: str = Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
    end: str = Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.101: the /energy/window body priced in EUR at the locked EDP tariff (bill_check.py:28-29, no VAT).

    Same bearer (401/500 before 422). ``start`` and ``end`` are required YYYY-MM-DD; 422 when missing,
    malformed, not a real date, outside 2020-01-01..2100-12-31, end before start, or longer than 400
    days (bill-check bounds). Rounding is the bill-check rule for the window. pending and unknown
    windows have null EUR, never 0.00. 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``.
    No 504. GET only.
    """
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time
    from app.energy_window import build_window, parse_window
    from app.energy_window_cost import build_window_cost

    try:
        day_start, day_end = parse_window(start, end)
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from None
    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_window(get_snapshots(), now=now, tz=zone, start=day_start, end=day_end)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return build_window_cost(body)


@app.get("/telemetry/mystique/energy/weeks/cost")
async def mystique_weeks_cost(
    weeks: int = Query(default=8, ge=1, le=57),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.98: the /energy/weeks rows priced in EUR at the locked EDP tariff (bill_check.py:28-29, no VAT).

    Same bearer, ``weeks`` default 8 range 1-57 (422 outside; 401/500 before 422) and error order as
    /energy/weeks: 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504 (snapshots
    only; no live energy_wh needed). Rounding is the bill-check rule per week. Weeks with no kWh, and the
    current week on its Monday (``days_covered`` 0), have null EUR. GET only.
    """
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time
    from app.energy_weeks import build_weeks
    from app.energy_weeks_cost import build_weeks_cost

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_weeks(get_snapshots(), now=now, tz=zone, weeks=weeks)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return build_weeks_cost(body)


@app.get("/telemetry/mystique/energy/weeks")
async def mystique_iso_weeks(
    weeks: int = Query(default=8, ge=1, le=57),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.95: ISO-8601 calendar-week kWh (Monday 00:00 to Monday 00:00, MAGNETO_TZ) from the midnight snapshots.

    Same bearer (401/500 before 422). ``weeks`` default 8, range 1-57 (422 outside). Oldest week first,
    ending with the current week (in_progress). Readings are the Monday snapshots; no interpolation.
    503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504. GET only.
    """
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time
    from app.energy_weeks import build_weeks

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_weeks(get_snapshots(), now=now, tz=zone, weeks=weeks)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return body


@app.get("/telemetry/mystique/energy/window")
async def mystique_window_kwh(
    start: str = Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
    end: str = Query(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.89: kWh between two local calendar dates (start..end inclusive) from the midnight snapshots.

    Same bearer (401/500 before 422). ``start`` and ``end`` are required YYYY-MM-DD; 422 when missing,
    malformed, not a real date, outside 2020-01-01..2100-12-31, end before start, or longer than 400
    days (bill-check bounds). Boundary readings are the snapshots of ``start`` and ``end`` + 1; no
    interpolation. 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504. GET only.
    """
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time
    from app.energy_window import build_window, parse_window

    try:
        day_start, day_end = parse_window(start, end)
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from None
    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_window(get_snapshots(), now=now, tz=zone, start=day_start, end=day_end)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return body


@app.get("/telemetry/mystique/energy/months/cost")
async def mystique_months_cost(
    months: int = Query(default=12, ge=1, le=13),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.86: the /energy/months rows priced in EUR at the locked EDP tariff (bill_check.py:28-29, no VAT).

    Same bearer, ``months`` default 12 range 1-13 (422 outside; 401/500 before 422) and error order as
    /energy/months: 503 ``timezone unavailable`` before 503 ``no energy snapshots yet``. No 504 (snapshots
    only; no live energy_wh needed). Rounding is the bill-check rule per month. Months with no kWh have null
    EUR. GET only.
    """
    from app.energy_months import build_months
    from app.energy_months_cost import build_months_cost
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_months(get_snapshots(), now=now, tz=zone, months=months)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return build_months_cost(body)


@app.get("/telemetry/mystique/energy/midnights")
async def mystique_energy_midnights(
    days: int = Query(default=31, ge=1, le=400),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.83: the stored Lisbon-midnight energy_wh readings, one row per local day (dense, oldest first).

    Same bearer as the other telemetry routes (401/500 before 422). ``days`` default 31,
    range 1-400 (422 outside). 503 ``timezone unavailable`` is checked before 503
    ``no energy snapshots yet``. No 504 (snapshots only, same family as /energy/months). GET only.
    """
    from app.energy_midnights import build_midnights
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_midnights(get_snapshots(), now=now, tz=zone, days=days)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return body


@app.get("/telemetry/mystique/energy/months")
async def mystique_energy_months(
    months: int = Query(default=12, ge=1, le=13),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.64: calendar-month kWh from Lisbon-midnight energy_wh snapshots.

    Same bearer as the other telemetry routes (401/500 before 422). ``months``
    default 12, range 1–13 (422 outside). 503 ``timezone unavailable`` is
    checked before 503 ``no energy snapshots yet``. No 504 (snapshots only,
    same family as bill-check). GET only.
    """
    from app.energy_months import build_months
    from app.energy_snapshots import get_snapshots
    from app.energy_today import load_zone, wall_time

    zone = load_zone()
    if zone is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="timezone unavailable",
        )
    now = wall_time()
    body = build_months(get_snapshots(), now=now, tz=zone, months=months)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no energy snapshots yet",
        )
    return body


@app.get("/telemetry/sabretooth/status")
async def sabretooth_status(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sabretooth_status()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sabretooth status yet",
        )
    _require_link("sabretooth status")
    return {"status": value}


@app.get("/telemetry/sabretooth/link-health")
async def sabretooth_link_health(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.44: read-only Sabretooth link health from qe/asteroid-m/sabretooth/status
    (retained birth + LWT, QoS 1; contract v0.1 @3141b0b). Always 200 when authorized.
    Memory counters reset on process restart; nothing is persisted.
    Limit: a stray 'offline' delivered after a newer birth shows Sabretooth offline, and
    counts a transition, until its next birth. The LWT can arrive up to ~45 s after the loss.
    repeat_online depends on Sabretooth firmware publishing a birth on every connect
    (sabretooth src/mqtt_status.cpp:98 @c080afcd). The MQTT contract does not guarantee it.
    It is not a reconnect count.
    changed_across_api_gap is a lower bound: at least 1, possibly 0 if it flapped back.
    A gap that ends in the same state counts 0 even if Sabretooth flapped during it.
    """
    from app.mqtt_cache import get_sabretooth_link_snapshot

    return await get_sabretooth_link_snapshot()


@app.get("/telemetry/sabretooth/link-health/transitions")
async def sabretooth_link_health_transitions(
    window_s: int = Query(default=86400, ge=60, le=86400),
    limit: int = Query(default=200, ge=1, le=500),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.119: read-only Sabretooth link-health transitions from the existing in-memory ring.

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 86400, range 60-86400. ``limit`` default 200, range 1-500.
    Always 200 when authorized. No 503 and no 504: past transitions stay valid
    during MQTT outages. GET only. Does not prune or mutate the ring.
    The LWT can arrive up to ~45 s after the loss.
    """
    from app.sabretooth_link_transitions import get_sabretooth_link_transitions_snapshot

    return await get_sabretooth_link_transitions_snapshot(window_s, limit)


@app.get("/telemetry/sabretooth/link-health/sessions")
async def sabretooth_link_health_sessions(
    window_s: int = Query(default=86400, ge=60, le=86400),
    limit: int = Query(default=200, ge=1, le=500),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.140: read-only Sabretooth completed online sessions from tracker.sessions.

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 86400, range 60-86400. ``limit`` default 200, range 1-500.
    Always 200 when authorized. No 503 and no 504: past sessions stay valid
    during MQTT outages. GET only. Does not prune or mutate the tracker.
    Window membership is by session end time, inclusive, matching the 24 h
    aggregate. The LWT can arrive up to ~45 s after the loss.
    """
    from app.sabretooth_link_sessions import get_sabretooth_link_sessions_snapshot

    return await get_sabretooth_link_sessions_snapshot(window_s, limit)


@app.get("/telemetry/leaves/age")
async def leaves_age(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.50: read-only age of the last live (retain=0) payload on each of the 49 subscribed topics,
    a live payload count per topic, and a per-device rollup (newest / oldest leaf age).
    Always 200 when authorized. age_s null = no live payload since the API started (retained
    replays are not counted). Memory only; counters reset on process restart. No 504.
    """
    from app.mqtt_cache import get_leaves_age_snapshot

    return await get_leaves_age_snapshot()


@app.get("/telemetry/sabretooth/dht/stats")
async def sabretooth_dht_stats(
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.50: read-only Sabretooth DHT stats over the last 1 h and 24 h (live samples only):
    min / max (with time) / mean / last per field, sample count, largest gap between live
    temperature samples. 401 -> 503 no live dht samples yet. No 504: past samples stay valid
    during outages; see last.age_s and api_mqtt. Memory only; resets on process restart.
    A DHT11 reading is the air at the sensor inside the panel, not room ambient.
    """
    from app.mqtt_cache import get_dht_stats_snapshot

    body = await get_dht_stats_snapshot()
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no live dht samples yet",
        )
    return body


@app.get("/telemetry/sabretooth/dht/history")
async def sabretooth_dht_history(
    window_s: int = Query(default=3600, ge=60, le=86400),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.110: read-only Sabretooth DHT samples from the existing in-memory ring.

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 3600, range 60-86400. 503 ``no live dht samples yet`` when
    the 24 h ring has no eligible live samples. No 504: past samples stay valid
    during outages. GET only. Does not prune or mutate the ring.
    """
    from app.dht_history import get_dht_history_snapshot

    body = await get_dht_history_snapshot(window_s)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no live dht samples yet",
        )
    return body


@app.get("/telemetry/sabretooth/dht/continuity")
async def sabretooth_dht_continuity(
    window_s: int = Query(default=3600, ge=60, le=86400),
    limit: int = Query(default=200, ge=1, le=500),
    _: None = Depends(require_bearer_token),
) -> dict[str, object]:
    """v1.125: read-only Sabretooth DHT receive gaps from the existing in-memory ring.

    Same bearer as the other telemetry routes (401 without; 401 precedes 422).
    ``window_s`` default 3600, range 60-86400. ``limit`` default 200, range 1-500,
    applied per field. 503 ``no live dht samples yet`` when the 24 h ring has no
    eligible live samples (same detail as /dht/history). No 504: past samples stay
    valid during outages. GET only. Does not prune or mutate the ring.
    """
    from app.sabretooth_dht_continuity import get_sabretooth_dht_continuity_snapshot

    body = await get_sabretooth_dht_continuity_snapshot(window_s, limit)
    if body is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no live dht samples yet",
        )
    return body


@app.get("/telemetry/sabretooth/dht")
async def sabretooth_dht(_: None = Depends(require_bearer_token)) -> dict[str, float]:
    temperature_c, humidity_pct = get_last_dht()
    if temperature_c is None or humidity_pct is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no dht yet",
        )
    _require_link("dht")
    _require_fresh("dht", DHT_TEMP_TOPIC, DHT_HUM_TOPIC)
    return {"temperature_c": temperature_c, "humidity_pct": humidity_pct}


@app.get("/telemetry/sabretooth/sentinel/door")
async def sentinel_door(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_door()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel door yet",
        )
    _require_link("sentinel door")
    return {"door": value}


@app.get("/telemetry/sabretooth/sentinel/manual")
async def sentinel_manual(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_manual()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel manual yet",
        )
    _require_link("sentinel manual")
    return {"manual": value}


@app.get("/telemetry/sabretooth/sentinel/auto")
async def sentinel_auto(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_auto()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel auto yet",
        )
    _require_link("sentinel auto")
    return {"auto": value}


@app.get("/telemetry/sabretooth/sentinel/cmd-230v")
async def sentinel_cmd_230v(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_cmd_230v()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel cmd-230v yet",
        )
    _require_link("sentinel cmd-230v")
    return {"cmd_230v": value}


@app.get("/telemetry/sabretooth/sentinel/d1")
async def sentinel_d1(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d1()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d1 yet",
        )
    _require_link("sentinel d1")
    return {"d1": value}


@app.get("/telemetry/sabretooth/sentinel/d2")
async def sentinel_d2(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d2()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d2 yet",
        )
    _require_link("sentinel d2")
    return {"d2": value}


@app.get("/telemetry/sabretooth/sentinel/d3")
async def sentinel_d3(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d3()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d3 yet",
        )
    _require_link("sentinel d3")
    return {"d3": value}


@app.get("/telemetry/sabretooth/sentinel/d4")
async def sentinel_d4(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d4()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d4 yet",
        )
    _require_link("sentinel d4")
    return {"d4": value}


@app.get("/telemetry/sabretooth/sentinel/d5")
async def sentinel_d5(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d5()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d5 yet",
        )
    _require_link("sentinel d5")
    return {"d5": value}


@app.get("/telemetry/sabretooth/sentinel/d6")
async def sentinel_d6(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d6()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d6 yet",
        )
    _require_link("sentinel d6")
    return {"d6": value}


@app.get("/telemetry/sabretooth/sentinel/d7")
async def sentinel_d7(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d7()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d7 yet",
        )
    _require_link("sentinel d7")
    return {"d7": value}


@app.get("/telemetry/sabretooth/sentinel/d8")
async def sentinel_d8(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d8()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d8 yet",
        )
    _require_link("sentinel d8")
    return {"d8": value}


@app.get("/telemetry/sabretooth/sentinel/d9")
async def sentinel_d9(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_d9()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel d9 yet",
        )
    _require_link("sentinel d9")
    return {"d9": value}


@app.get("/telemetry/sabretooth/sentinel/kb")
async def sentinel_kb(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_kb()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel kb yet",
        )
    _require_link("sentinel kb")
    return {"kb": value}


@app.get("/telemetry/sabretooth/sentinel/k1")
async def sentinel_k1(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k1()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k1 yet",
        )
    _require_link("sentinel k1")
    return {"k1": value}


@app.get("/telemetry/sabretooth/sentinel/k2")
async def sentinel_k2(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k2()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k2 yet",
        )
    _require_link("sentinel k2")
    return {"k2": value}


@app.get("/telemetry/sabretooth/sentinel/k3")
async def sentinel_k3(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k3()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k3 yet",
        )
    _require_link("sentinel k3")
    return {"k3": value}


@app.get("/telemetry/sabretooth/sentinel/k4")
async def sentinel_k4(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k4()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k4 yet",
        )
    _require_link("sentinel k4")
    return {"k4": value}


@app.get("/telemetry/sabretooth/sentinel/k5")
async def sentinel_k5(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k5()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k5 yet",
        )
    _require_link("sentinel k5")
    return {"k5": value}


@app.get("/telemetry/sabretooth/sentinel/k6")
async def sentinel_k6(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k6()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k6 yet",
        )
    _require_link("sentinel k6")
    return {"k6": value}


@app.get("/telemetry/sabretooth/sentinel/k7")
async def sentinel_k7(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k7()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k7 yet",
        )
    _require_link("sentinel k7")
    return {"k7": value}


@app.get("/telemetry/sabretooth/sentinel/k8")
async def sentinel_k8(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k8()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k8 yet",
        )
    _require_link("sentinel k8")
    return {"k8": value}


@app.get("/telemetry/sabretooth/sentinel/k9")
async def sentinel_k9(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_k9()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel k9 yet",
        )
    _require_link("sentinel k9")
    return {"k9": value}


@app.get("/telemetry/sabretooth/sentinel/id1")
async def sentinel_id1(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_sentinel_id1()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no sentinel id1 yet",
        )
    _require_link("sentinel id1")
    return {"id1": value}


@app.get("/telemetry/sabretooth/sentinel/inputs")
async def sentinel_inputs(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.06: one read-only snapshot of Sabretooth status + K1–K9/manual/auto (the 5 s inputs line).

    Same bearer token as every leaf (401 without). Always 200 when authorized; per-leaf null /
    link_down mirror the single routes' 503 / 504. GET only — no command path exists.
    """
    from app.mqtt_cache import get_sentinel_inputs_snapshot

    return await get_sentinel_inputs_snapshot()


@app.get("/telemetry/sabretooth/relays")
async def sabretooth_relays(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.27 (R1): read-only state of relays 00-15 + name map (00 KB, 01-09 K1-K9, 10-15 Reserva 1-6).

    Always 200 when authorized. stale from the status LWT / link grace / not seen since reconnect;
    echo_only_arming_unconfirmed is always true (an unarmed live16 board echoes in dry-run). GET only.
    """
    from app.mqtt_cache import get_relays_snapshot

    return await get_relays_snapshot()


@app.get("/telemetry/sabretooth/led/mode")
async def sabretooth_led_mode(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.116: read-only Sabretooth LED strip modes (asteroid-m, outdoor).

    Same bearer as the other telemetry routes (401 without). Always 200 when authorized.
    stale from the status LWT / link grace / not seen since reconnect / unknown mode.
    GET only. No Cache-Control header.
    """
    from app.mqtt_cache import get_led_mode_snapshot

    return await get_led_mode_snapshot()

@app.post("/control/sabretooth/relays/{rid}")
async def sabretooth_relay_command(
    rid: str,
    body: dict[str, object],
    request: Request,
    _: None = Depends(require_control_token),
) -> JSONResponse:
    """v1.36 (R3): command channels 01-15. Sends ON|OFF on the existing firmware command topic when the env flag is on.
    Returns result='sent' (never 'confirmed'). KB 00 excluded. No new topics.
    """
    from app.mqtt_cache import get_relays_snapshot
    from app.relay_command import command_relay, get_publisher

    state = body.get("state") if isinstance(body, dict) else None
    if not isinstance(state, str):
        return JSONResponse(status_code=422, content={"result": "refused", "reason": "invalid_body", "id": rid})
    # Audit source: client host/label only — never a token fragment (Teca nit).
    client = request.client
    source = f"lan:{client.host}" if client and client.host else "lan:unknown"
    snap = await get_relays_snapshot()
    code, out = await command_relay(rid, state, snapshot=snap, publisher=get_publisher(), source=source)
    return JSONResponse(status_code=code, content=out)



@app.get("/telemetry/sabretooth/sentinel/snapshot")
async def sentinel_snapshot(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.10: one read-only snapshot of Sabretooth status + all 24 Sentinel leaves (route-form names).

    Same bearer token as every leaf (401 without). Always 200 when authorized; per-leaf null /
    link_down mirror the single routes' 503 / 504 (never-seen beats link-down). GET only.
    """
    from app.mqtt_cache import get_sentinel_snapshot

    return await get_sentinel_snapshot()


@app.get("/telemetry/mystique/snapshot")
async def mystique_snapshot(_: None = Depends(require_bearer_token)) -> dict[str, object]:
    """v1.13: one read-only snapshot of Mystique power/V/A/Hz/Wh (+ energy_kwh).

    Same bearer token as every leaf (401 without). Always 200 when authorized; per leaf null with
    link_down / stale[leaf] mirroring the single routes' 503 / 504 (never-seen beats link-down). GET only.
    """
    from app.mqtt_cache import get_mystique_snapshot

    return await get_mystique_snapshot()


@app.get("/telemetry/apocalypse/status")
async def apocalypse_status(_: None = Depends(require_bearer_token)) -> dict[str, str]:
    value = get_last_apocalypse_status()
    if value is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="no apocalypse status yet",
        )
    _require_link("apocalypse status")
    return {"status": value}
