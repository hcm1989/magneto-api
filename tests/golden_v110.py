"""v1.10 helper: every existing GET (status, content-type, raw body) under frozen clocks + fixed cache.

Used by tests/test_sentinel_snapshot.py T7 against tests/fixtures/v110_existing_golden.json, recorded on
main e2adf60 with `PYTHONPATH=. python -m tests.golden_v110 > tests/fixtures/v110_existing_golden.json`.

Clocks are frozen by patching time.time / mqtt_cache._clock and the energy wall
clock (never by editing bodies). Every existing GET route is dumped; a route whose body still moves
between two dumps is listed in UNFROZEN (status + content-type pinned, body not) instead of dropped.
The docs routes (/openapi.json, /docs, /docs/oauth2-redirect, /redoc) are not telemetry: /openapi.json
has its own diff test (only the new path + info.version may change); the HTML docs pages are pinned
by status + content-type.
"""
from __future__ import annotations

import json
import os
import tempfile
import time
from contextlib import contextmanager

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "15")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

SOURCE = "magneto-api e2adf60"
DOCS = ("/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc")
NEW = ("/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/sabretooth/sentinel/snapshot", "/telemetry/mystique/snapshot",
       "/telemetry/mystique/energy/snapshot", "/telemetry/mystique/power/recent", "/telemetry/sabretooth/relays", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger")  # v1.13: + mystique snapshot; v1.19: + energy snapshot; v1.21: + power/recent; v1.27: + relays; v1.44: + link-health; v1.50: + leaves/age, dht/stats; v1.53: + energy/cost; v1.58: + power/continuity; v1.61: + power/stats; v1.64: + energy/months; v1.86: + energy/months/cost; v1.89: + energy/window; v1.98: + energy/weeks/cost; v1.101: + energy/window/cost; v1.104: + energy/daily; v1.107: + energy/daily/cost; v1.110: + dht/history; v1.116: + led/mode; v1.119: + link-health/transitions; v1.122: + power/continuity/gaps; v1.125: + dht/continuity; v1.128: + energy/hours/cost; v1.131: + loadshed/dryrun/table; v1.134: + energy/pending; v1.137: + loadshed/dryrun/active; v1.143: + loadshed/dryrun/trigger
EXTRA_QUERIES = ("/telemetry/mystique/energy/days?days=7", "/telemetry/mystique/energy/days?days=1",
                 "/events?limit=5")
SENT = ["door", "manual", "auto", "cmd-230v", "d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9",
        "kb", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "id1"]
WALL0 = 1792200000.0  # 2026-10-17 ~01:00 Europe/Lisbon
MONO0 = 50000.0
UNFROZEN: list[str] = []  # filled by the GEN run: routes whose body moves even with frozen clocks


def existing_gets(app) -> list[str]:
    ps = [r.path for r in app.routes if "GET" in getattr(r, "methods", set())]
    return [p for p in ps if p not in DOCS and p not in NEW] + list(EXTRA_QUERIES)


@contextmanager
def frozen(mc, et, wall: float, mono: float):
    real_t, real_clock = time.time, mc._clock
    time.time = lambda: wall
    mc._clock = lambda: mono
    et.set_wall_time_for_tests(lambda: wall)
    try:
        yield
    finally:
        time.time, mc._clock = real_t, real_clock
        et.set_wall_time_for_tests(None)


def set_sentinel(mc, *, link: str, values: bool, mono: float) -> None:
    mc._link_down_since = None if link == "up" else mono - (5.0 if link == "grace" else 40.0)
    for s in SENT:
        setattr(mc, "_last_sentinel_" + s.replace("-", "_"),
                ("CLOSED" if s == "door" else ("ON" if s in ("k1", "manual") else "OFF")) if values else None)
    mc._last_status = "online" if values else None
    mc._last_apocalypse_status = "online" if values else None


def populate_mystique(mc, et, wall: float) -> None:
    """Real ingest path (inject_live_for_tests) with frozen clocks: power/V/I/f/energy/dht."""
    mc.mark_link_up_for_tests()
    for leaf, raw in (("power_w", "2410"), ("voltage_v", "231.4"), ("current_a", "10.1"),
                      ("frequency_hz", "50.01"), ("energy_wh", "1234567"), ("dht", "21.4\n48")):
        mc.inject_live_for_tests(leaf, raw)


def _dump_scene(out, client, token, mc, et, scene: str, link: str, values: bool, mystique: bool, paths) -> None:
    mono = MONO0
    with frozen(mc, et, WALL0, mono):
        mc.reset_for_tests()
        mc._boot_t, mc._boot_mono = WALL0 - 3600.0, mono - 3600.0
        if mystique:
            populate_mystique(mc, et, WALL0)
        set_sentinel(mc, link=link, values=values, mono=mono)
        for p in paths:
            for auth in (True, False):
                r = client.get(p, headers={"Authorization": f"Bearer {token}"} if auth else {})
                out[f"{scene}|{auth}|{p}"] = [r.status_code, r.headers.get("content-type"), _v127_strip(p, r.text)]


def _v127_strip(path: str, text: str) -> str:
    """v1.27: ingest health gained an additive `relay_state_rejects` key (16 ids). It is checked
    by tests/test_relays_state.py; here it is removed only when it is exactly all-zero, so every other
    byte of the frozen ingest body is still compared."""
    if path != "/telemetry/mystique/ingest":
        return text
    try:
        d = json.loads(text)
    except ValueError:
        return text
    if isinstance(d, dict) and d.get("relay_state_rejects") == {f"{i:02d}": 0 for i in range(16)}:
        del d["relay_state_rejects"]
        return json.dumps(d, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return text


SCENES = [(f"{link}-{'vals' if v else 'empty'}{'-myst' if m else ''}", link, v, m)
          for m in (False, True) for link in ("up", "grace", "past") for v in (True, False)]


def dump(client, token: str) -> dict:
    import app.main as api
    import app.mqtt_cache as mc
    from app import energy_today as et

    saved = {k: os.environ.get(k) for k in ("MAGNETO_LINK_GRACE_S", "MAGNETO_STALE_TTL_S", "MAGNETO_STATE_PATH", "MAGNETO_TZ")}
    os.environ.update({"MAGNETO_LINK_GRACE_S": "15", "MAGNETO_STALE_TTL_S": "30", "MAGNETO_TZ": "Europe/Lisbon",
                       "MAGNETO_STATE_PATH": os.path.join(tempfile.mkdtemp(prefix="g110-"), "state.json")})
    out: dict = {}
    try:
        paths = existing_gets(api.app)
        for scene, link, v, m in SCENES:
            _dump_scene(out, client, token, mc, et, scene, link, v, m, paths)
        for p in DOCS[1:]:
            r = client.get(p)
            out[f"docs|{p}"] = [r.status_code, r.headers.get("content-type"), None]
    finally:
        for k, v in saved.items():
            os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        mc.reset_for_tests()
    return out


def unfrozen_keys(a: dict, b: dict) -> list[str]:
    return sorted({k.split("|", 2)[-1] for k in a if a[k] != b.get(k)})


if __name__ == "__main__":
    from fastapi.testclient import TestClient
    from app.main import app

    tok = os.environ["MAGNETO_API_TOKEN"]
    c = TestClient(app)  # no lifespan: no broker connect, no workers
    a = dump(c, tok)
    time.sleep(1.2)
    b = dump(c, tok)
    moving = unfrozen_keys(a, b)
    for k in a:
        if k.split("|", 2)[-1] in moving:
            a[k][2] = None  # body not pinned: listed, never dropped
    print(json.dumps({"_source": SOURCE, "unfrozen": moving, "routes": existing_gets(app), "bodies": a},
                     indent=0, sort_keys=True))
