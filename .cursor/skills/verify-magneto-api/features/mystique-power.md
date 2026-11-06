# Mystique power

`GET /telemetry/mystique/power` returns the last cached `power_w`. With no MQTT worker and an empty cache the route tells the caller there is no sample yet.

## Sub-features

- `power-empty` returns `503` and `detail` `no power_w yet` for a valid token.

## How to get to it (user POV)

- Send `GET /telemetry/mystique/power` with `Authorization: Bearer verify-token`.

## Driving it with curl

Preconditions:

- Launch used `MAGNETO_TEST_FAST=1`, so nothing has written `power_w`.
- Doctor shows this run's pid.
- The telemetry-auth missing-token check is not required first, but a `401` here means the header was wrong.

- **Read power.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/mystique-power/body.json -w '%{http_code}' -H 'Authorization: Bearer verify-token' http://127.0.0.1:8765/telemetry/mystique/power`. The code is `503`. The body `detail` is `no power_w yet`.

## Gotchas

- Publishing `qe/asteroid-m/mystique/power_w` to a real broker is out of scope for this skill. Do not do it to turn the `503` into `200`.
- A `504` means the cache has a value that failed the freshness rule. That is not the empty-cache proof.
- The token has to match `MAGNETO_API_TOKEN` exactly. `verify-token` is the launch value.
