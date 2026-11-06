---
name: verify-magneto-api
description: Drive magneto-api over HTTP on localhost and prove a route from the feature map. Use when changing FastAPI routes, auth, or the served version, before calling the API done.
---

# Verify magneto-api

magneto-api is a FastAPI process. A user calls HTTP GET routes. This skill starts one local process and checks one route with curl. It does not open a serial port, flash firmware, or talk to the Pi, Mosquitto, or a live cluster.

The local process sets `MAGNETO_TEST_FAST=1`, so the MQTT worker does not start. The link timer starts down at import, so `/health` reports `mqtt` `down` and `mqtt_down_for_s` equal to how long the process has been up. That is the import default, not a broker you stopped. A run on the Pi will not set `MAGNETO_TEST_FAST`, and the worker there can mark the link up. That difference stays unverified until someone runs this skill on the Pi, which this task forbids.

## Launch

Use a free port. The commands below use `8765`. Change every `8765` together if that port is taken.

```bash
mkdir -p /tmp/verify-magneto-api/evidence/health
cd "$(git rev-parse --show-toplevel)"
export MAGNETO_API_TOKEN=verify-token
export MQTT_HOST=127.0.0.1
export MQTT_PORT=1
export MAGNETO_TEST_FAST=1
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8765 \
  > /tmp/verify-magneto-api/uvicorn.log 2>&1 &
echo $! > /tmp/verify-magneto-api/uvicorn.pid
```

Ready when this prints `200`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' --retry 20 --retry-delay 0 --retry-connrefused \
  http://127.0.0.1:8765/health
```

The log line `magneto-api started` is in `/tmp/verify-magneto-api/uvicorn.log`. Ready means `/health` returns `200` and a JSON object whose `status` is `ok`.

Two runs need two ports and two pid files. Do not start a second process on `8765`.

## Doctor

Run this before a drive when a request fails.

```bash
pid=$(cat /tmp/verify-magneto-api/uvicorn.pid)
ps -p "$pid" -o pid=,cmd=
curl -sS -D - http://127.0.0.1:8765/health
curl -sS http://127.0.0.1:8765/openapi.json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["info"]["title"], d["info"]["version"])'
```

The process command must be `uvicorn` and the pid must be the one this run wrote. The title is `magneto-api`. The version is the `version=` argument on `FastAPI(...)` in `app/main.py` (currently `0.106.0`). `pyproject.toml` stays `0.11.0` and is the wrong version to print here.

Stop if the pid is dead, the port answers from another command, or the title is not `magneto-api`.

## Drive

Use curl. The feature map is `.cursor/skills/verify-magneto-api/features/README.md`. Drive the feature file that matches the change. One feature is enough for a first proof.

Stable handles are the route paths and the JSON keys in those files. Do not inject cache values through test helpers when the feature says to use HTTP.

## Evidence

Write proof under `/tmp/verify-magneto-api/evidence/<feature>/`. Keep the request, the status code, and the response body. For a route that changes server state, also record a second GET that shows the new state. This API's mapped routes are read-only, so the second GET should match the first.

`MAGNETO_TEST_FAST` skips the MQTT worker. Confirm that skip from the log. `magneto-api started` is present and `MQTT link up` is absent. Do not treat the flag name as proof.

## Cleanup

Kill the pid this run stored. Do not kill by process name.

```bash
pid=$(cat /tmp/verify-magneto-api/uvicorn.pid)
kill "$pid"
wait "$pid" 2>/dev/null || true
rm -f /tmp/verify-magneto-api/uvicorn.pid /tmp/verify-magneto-api/uvicorn.log
```

Leave `/tmp/verify-magneto-api/evidence/` in place.

## Helpers

This skill has no helper script. The commands above are the interface.
