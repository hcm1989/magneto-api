"""v1.21 helper: every existing GET at main 276e859 (incl. the v1.10/v1.13/v1.19 snapshots), byte-pinned.

Reuses the v1.10 frozen-clock scenes (tests/golden_v110.py); only the v1.21 path is "new".
Recorded on main 276e859 BEFORE the change with
`PYTHONPATH=. python -m tests.golden_v121 > tests/fixtures/v121_existing_golden.json`
and `PYTHONPATH=. python -m tests.golden_v121 openapi > tests/fixtures/v121_openapi_main.json`.
"""
from __future__ import annotations

import json
import sys
import time

from tests import golden_v110 as g10

SOURCE = "magneto-api 276e859"
NEW = ("/telemetry/mystique/energy/midnights", "/state/persist", "/telemetry/mystique/power/recent", "/telemetry/sabretooth/relays", "/telemetry/sabretooth/link-health", "/telemetry/leaves/age", "/telemetry/sabretooth/dht/stats", "/telemetry/mystique/energy/cost", "/telemetry/mystique/power/continuity", "/telemetry/mystique/power/stats", "/telemetry/mystique/energy/months", "/telemetry/mystique/energy/months/cost", "/telemetry/mystique/energy/window", "/telemetry/mystique/energy/weeks", "/telemetry/mystique/energy/weeks/cost", "/telemetry/mystique/energy/window/cost", "/telemetry/mystique/energy/daily", "/telemetry/mystique/energy/daily/cost", "/telemetry/sabretooth/dht/history", "/telemetry/sabretooth/led/mode", "/telemetry/sabretooth/link-health/transitions", "/telemetry/mystique/power/continuity/gaps", "/telemetry/sabretooth/dht/continuity", "/telemetry/mystique/energy/hours/cost", "/loadshed/dryrun/table", "/telemetry/mystique/energy/pending", "/loadshed/dryrun/active", "/telemetry/sabretooth/link-health/sessions", "/loadshed/dryrun/trigger")  # v1.27: + relays; v1.44: + link-health; v1.50: + leaves/age, dht/stats; v1.53: + energy/cost; v1.58: + power/continuity; v1.61: + power/stats; v1.64: + energy/months; v1.86: + energy/months/cost; v1.89: + energy/window; v1.98: + energy/weeks/cost; v1.101: + energy/window/cost; v1.104: + energy/daily; v1.107: + energy/daily/cost; v1.110: + dht/history; v1.116: + led/mode; v1.119: + link-health/transitions; v1.122: + power/continuity/gaps; v1.125: + dht/continuity; v1.128: + energy/hours/cost; v1.131: + loadshed/dryrun/table; v1.134: + energy/pending; v1.137: + loadshed/dryrun/active; v1.140: + link-health/sessions; v1.143: + loadshed/dryrun/trigger
EXTRA = ("/telemetry/mystique/energy/snapshot?days=1", "/telemetry/mystique/energy/snapshot?days=31")


def existing_gets(app) -> list[str]:
    ps = [r.path for r in app.routes if "GET" in getattr(r, "methods", set())]
    return [p for p in ps if p not in g10.DOCS and p not in NEW] + list(g10.EXTRA_QUERIES) + list(EXTRA)


def dump(client, token: str) -> dict:
    real = g10.existing_gets
    g10.existing_gets = existing_gets
    try:
        return g10.dump(client, token)
    finally:
        g10.existing_gets = real


if __name__ == "__main__":
    from fastapi.testclient import TestClient
    from app.main import app

    c = TestClient(app)
    tok = g10.os.environ["MAGNETO_API_TOKEN"]
    if sys.argv[1:] == ["openapi"]:  # v1.43: /openapi.json is behind the bearer token
        r = c.get("/openapi.json", headers={"Authorization": f"Bearer {tok}"})
        print(json.dumps(r.json(), indent=0, sort_keys=True))
        raise SystemExit(0)
    a = dump(c, tok)
    time.sleep(1.2)
    b = dump(c, tok)
    moving = g10.unfrozen_keys(a, b)
    for k in a:
        if k.split("|", 2)[-1] in moving:
            a[k][2] = None
    print(json.dumps({"_source": SOURCE, "unfrozen": moving, "routes": existing_gets(app), "bodies": a},
                     indent=0, sort_keys=True))
