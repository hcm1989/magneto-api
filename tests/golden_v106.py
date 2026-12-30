"""v1.06 helper: deterministic cache state + every existing GET (status, headers subset, raw body).

Used by tests/test_sentinel_inputs.py T7 (byte-identical vs tests/fixtures/v106_existing_golden.json,
recorded on main 54d1f5c with `python -m tests.golden_v106 > tests/fixtures/v106_existing_golden.json`).
Volatile fields (wall/monotonic clocks) are frozen by patching the clocks, never by editing bodies.
"""
from __future__ import annotations

import json
import os

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MQTT_HOST", "127.0.0.1")
os.environ.setdefault("MQTT_PORT", "1")
os.environ.setdefault("MAGNETO_LINK_GRACE_S", "15")
os.environ.setdefault("MAGNETO_STALE_TTL_S", "30")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

SENT = ["door", "manual", "auto", "cmd-230v", "d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9",
        "kb", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "id1"]
PATHS = ["/health", "/telemetry/sabretooth/status", "/telemetry/apocalypse/status",
         "/telemetry/sabretooth/dht", "/loadshed/dryrun",
         "/telemetry/mystique/power", "/telemetry/mystique/voltage"] + [f"/telemetry/sabretooth/sentinel/{s}" for s in SENT]
NEW = ("/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger")  # v1.116: PATHS stays the v1.06 subset; the new route is allowlisted here; v1.119: + link-health/transitions; v1.122: + power/continuity/gaps; v1.125: + dht/continuity; v1.128: + energy/hours/cost; v1.131: + loadshed/dryrun/table; v1.134: + energy/pending; v1.137: + loadshed/dryrun/active; v1.140: + link-health/sessions; v1.143: + loadshed/dryrun/trigger


def set_state(mc, *, link: str, values: bool) -> None:
    """link: up | grace (down 5 s) | past (down 40 s). values: cache populated or all None."""
    now = mc._clock()
    mc._link_down_since = None if link == "up" else now - (5.0 if link == "grace" else 40.0)
    for s in SENT:
        g = "_last_sentinel_" + s.replace("-", "_")
        setattr(mc, g, ("CLOSED" if s == "door" else ("ON" if s in ("k1", "manual") else "OFF")) if values else None)
    mc._last_status = "online" if values else None
    mc._last_apocalypse_status = "online" if values else None


def dump(client, token: str) -> dict:
    import app.mqtt_cache as mc

    out = {}
    saved = {k: os.environ.get(k) for k in ("MAGNETO_LINK_GRACE_S", "MAGNETO_STALE_TTL_S")}
    os.environ["MAGNETO_LINK_GRACE_S"], os.environ["MAGNETO_STALE_TTL_S"] = "15", "30"  # fixed, CI uses 0
    try:
        _dump_into(out, client, token, mc)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    return out


def _dump_into(out: dict, client, token: str, mc) -> None:
    for link in ("up", "grace", "past"):
        for values in (True, False):
            set_state(mc, link=link, values=values)
            for p in PATHS:
                if p == "/loadshed/dryrun":
                    continue  # time-derived body; covered by its own suite
                for auth in (True, False):
                    r = client.get(p, headers={"Authorization": f"Bearer {token}"} if auth else {})
                    out[f"{link}|{values}|{auth}|{p}"] = [r.status_code, r.headers.get("content-type"), r.text]


if __name__ == "__main__":
    from fastapi.testclient import TestClient
    from app.main import app

    with TestClient(app) as c:
        print(json.dumps({"_source": "magneto-api 54d1f5c", "bodies": dump(c, os.environ["MAGNETO_API_TOKEN"])}, indent=0, sort_keys=True))
