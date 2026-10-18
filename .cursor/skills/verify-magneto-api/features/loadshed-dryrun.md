# Load-shed dry run

`GET /loadshed/dryrun` reports what the gateway would shed. The default mode is off. The route does not publish MQTT.

## Sub-features

- `dryrun-off` returns `200` with `mode` `off`, `gate` `off`, and `dryrun` true.
- `dryrun-auth` returns `401` when the bearer token is missing.

## How to get to it (user POV)

- Send `GET /loadshed/dryrun` with `Authorization: Bearer verify-token`.
- Send the same path with no `Authorization` header.

## Driving it with curl

Preconditions:

- `MAGNETO_LOADSHED` is unset, so the mode stays off.
- Launch has finished and doctor shows this run's pid.

- **Read the dry run.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/loadshed-dryrun/body.json -w '%{http_code}' -H 'Authorization: Bearer verify-token' http://127.0.0.1:8765/loadshed/dryrun`. The code is `200`. The body has `mode` `off`, `gate` `off`, `dryrun` true, and `would_shed` `[]`.
- **Missing token.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/loadshed-dryrun/missing.json -w '%{http_code}' http://127.0.0.1:8765/loadshed/dryrun`. The code is `401`.

## Gotchas

- Do not set `MAGNETO_LOADSHED` to a live command mode. This repo's client cannot publish, and this skill must not invent a topic.
- `dryrun` true in the off body does not mean the mode is `dryrun`. Read `mode`.
- A table file under `/etc/magneto-loadshed.json` is not required while the mode is off.
