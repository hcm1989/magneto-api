# magneto-api verification map

Read this index, then the feature file for the route you need to prove. The app is an HTTP API. There is no browser UI in this repo.

## Baseline preconditions

- Start one uvicorn process with the Launch commands in `../SKILL.md`.
- `MAGNETO_API_TOKEN` is `verify-token`.
- `MQTT_HOST` is `127.0.0.1` and `MQTT_PORT` is `1`.
- `MAGNETO_TEST_FAST` is `1`, so this process does not open a broker connection.
- Do not point `MQTT_HOST` at the house broker.
- Drive only the process whose pid is in `/tmp/verify-magneto-api/uvicorn.pid`.

## Driving conventions

- Send HTTP with curl against `http://127.0.0.1:8765`.
- Treat each route path and JSON key as a literal.
- A missing bearer token is the string absence of an `Authorization` header, not an empty token, unless the feature says otherwise.
- Keep proof files under `/tmp/verify-magneto-api/evidence/`. Cleanup must not delete them.

## Proof and skip reporting

- Save the curl command, the status code, and the body.
- Report a route you could not reach with the command you ran and the unmet precondition.
- Do not mark a skipped route verified because a different route returned `200`.

## Features

- [Health](./health.md) is `GET /health` with no token.
- [Telemetry auth](./telemetry-auth.md) is the `401` on a telemetry route with no bearer token.
- [Mystique power](./mystique-power.md) is `GET /telemetry/mystique/power` when the cache is empty.
- [OpenAPI](./openapi.md) is `GET /openapi.json` and the served version.
- [Load-shed dry run](./loadshed-dryrun.md) is `GET /loadshed/dryrun` in the default off mode.
