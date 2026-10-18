# Telemetry auth

Telemetry routes reject a caller who does not send the bearer token. `GET /health` is not one of those routes.

## Sub-features

- `auth-missing` returns `401` when the `Authorization` header is absent.
- `auth-wrong` returns `401` when the token is not `MAGNETO_API_TOKEN`.

## How to get to it (user POV)

- Send `GET /telemetry/mystique/power` with no `Authorization` header.
- Send the same path with `Authorization: Bearer wrong-token`.

## Driving it with curl

Preconditions:

- Launch has finished and doctor shows this run's pid.
- `MAGNETO_API_TOKEN` is `verify-token`.

- **Missing token.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/telemetry-auth/missing.json -w '%{http_code}' http://127.0.0.1:8765/telemetry/mystique/power`. The code is `401`. The body `detail` is `Missing or invalid Authorization header`.
- **Wrong token.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/telemetry-auth/wrong.json -w '%{http_code}' -H 'Authorization: Bearer wrong-token' http://127.0.0.1:8765/telemetry/mystique/power`. The code is `401`. The body `detail` is `Invalid token`.

## Gotchas

- An empty `MAGNETO_API_TOKEN` makes the route return `500` with `detail` `MAGNETO_API_TOKEN is not configured`. Fix the environment and launch again. Do not treat `500` as a passed auth check.
- `/health` returns `200` with no token. A proof that only calls `/health` does not prove auth.
