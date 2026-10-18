# Health

`GET /health` tells a caller whether the process is up. It does not require a bearer token.

## Sub-features

- `health-ok` returns `200` and `status` `ok`.
- `health-mqtt` includes `mqtt` and `mqtt_down_for_s` when the link grace is above zero.

## How to get to it (user POV)

- Send `GET /health` with no `Authorization` header.

## Driving it with curl

Preconditions:

- The Launch commands in `../SKILL.md` have finished and `/health` already returned `200` once.
- `MAGNETO_LINK_GRACE_S` is unset, so the grace stays at the default of 15 seconds.
- Doctor shows the pid from this run.

- **Request health.** Run `mkdir -p /tmp/verify-magneto-api/evidence/health` and then `curl -sS -D /tmp/verify-magneto-api/evidence/health/headers.txt -o /tmp/verify-magneto-api/evidence/health/body.json -w '%{http_code}' http://127.0.0.1:8765/health`. The printed code is `200`.
- **Read the body.** Run `python3 -c 'import json; b=json.load(open("/tmp/verify-magneto-api/evidence/health/body.json")); assert b["status"]=="ok" and b["mqtt"]=="down" and isinstance(b["mqtt_down_for_s"], int); print(b)'`. The object has `status` `ok`, `mqtt` `down`, and an integer `mqtt_down_for_s`.
- **Confirm the skip.** Run `grep -c 'MQTT link up' /tmp/verify-magneto-api/uvicorn.log || true`. The count is `0`.

## Gotchas

- `mqtt` `down` with `MAGNETO_TEST_FAST=1` is the import default. The worker never runs, so the link never flips to up. Do not start Mosquitto to change it.
- Setting `MAGNETO_LINK_GRACE_S=0` drops `mqtt` and `mqtt_down_for_s`. The body is then only `{"status":"ok"}`. That shape is a different configuration, not a failed health check.
- `/health` stays `200` while telemetry routes return `504`. Do not use health to prove a leaf is fresh.
