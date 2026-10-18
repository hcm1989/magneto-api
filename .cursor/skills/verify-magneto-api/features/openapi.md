# OpenAPI

`GET /openapi.json` is the served API description. Its `info.version` is the FastAPI version, not the version in `pyproject.toml`.

## Sub-features

- `openapi-title` is `magneto-api`.
- `openapi-version` equals the `version=` argument in `app/main.py`.

## How to get to it (user POV)

- Send `GET /openapi.json` with no token.

## Driving it with curl

Preconditions:

- Launch has finished and doctor shows this run's pid.

- **Fetch the document.** Run `curl -sS -o /tmp/verify-magneto-api/evidence/openapi/body.json -w '%{http_code}' http://127.0.0.1:8765/openapi.json`. The code is `200`.
- **Read info.** Run `python3 -c 'import json; info=json.load(open("/tmp/verify-magneto-api/evidence/openapi/body.json"))["info"]; print(info["title"], info["version"])'`. The line is `magneto-api 0.106.0` until `app/main.py` changes. Then expect that file's new version, not `0.11.0`.

## Gotchas

- `pyproject.toml` says `0.11.0` on purpose. A proof that prints `0.11.0` from that file does not show the served version.
- Several tests also hardcode the served version. `python3 scripts/check_served_version.py` is the check that those literals still match `app/main.py`.
