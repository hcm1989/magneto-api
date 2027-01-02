"""v1.43: /openapi.json behind the API bearer token; /docs, /redoc, /docs/oauth2-redirect off; /health public.

D1-D8 run end to end through TestClient. Fail on main: /openapi.json and the docs pages answer 200 without a
token, the docs routes carry no auth dependency, app.openapi_url/docs_url/redoc_url are set, version 0.109.0.
D3 and D5 are regression guards (they pass on main too). Never talks to the Pi or a real broker.
"""
from __future__ import annotations

import os
import re
from pathlib import Path

os.environ.setdefault("MAGNETO_TEST_FAST", "1")

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

import app.main as api
from app.auth import require_bearer_token, require_control_token

ROOT = Path(__file__).resolve().parents[1]
DOCS = ("/docs", "/redoc", "/docs/oauth2-redirect")


def _auth() -> dict[str, str]:
    return {"Authorization": f"Bearer {os.environ['MAGNETO_API_TOKEN']}"}


@pytest.fixture
def c():
    return TestClient(api.app)


# D1 no Authorization header -> 401 (same answer as every telemetry route, app/auth.py:16-21)
def test_d1_openapi_no_header_401(c):
    r = c.get("/openapi.json")
    assert r.status_code == 401
    assert r.headers.get("www-authenticate") == "Bearer"
    assert r.json() == {"detail": "Missing or invalid Authorization header"}


# D2 wrong token -> 401 "Invalid token"
def test_d2_openapi_wrong_token_401(c):
    r = c.get("/openapi.json", headers={"Authorization": "Bearer wrong"})
    assert r.status_code == 401 and r.json() == {"detail": "Invalid token"}


# D3 right token -> 200, the same schema app.openapi() builds, and the route does not list itself
def test_d3_openapi_with_token_200_same_schema(c):
    r = c.get("/openapi.json", headers=_auth())
    assert r.status_code == 200 and r.headers["content-type"] == "application/json"
    body = r.json()
    assert body == api.app.openapi()
    assert body["info"]["version"] == api.app.version
    assert "/openapi.json" not in body["paths"]


# D4 the docs pages are off: 404 with and without the token
@pytest.mark.parametrize("p", DOCS)
@pytest.mark.parametrize("auth", [False, True])
def test_d4_docs_pages_gone(c, p, auth):
    assert c.get(p, headers=_auth() if auth else {}).status_code == 404


# D5 /health stays public and unchanged (no version field)
def test_d5_health_public(c):
    r = c.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    assert "version" not in r.json()


# D6 auth inventory: the only route without the bearer or control dependency is /health
def test_d6_auth_inventory():
    public = []
    for r in api.app.routes:
        if not isinstance(r, APIRoute):
            public.append(r.path)  # plain Starlette routes (FastAPI's docs routes) carry no dependency
            continue
        calls = {d.call for d in r.dependant.dependencies}
        if not calls & {require_bearer_token, require_control_token}:
            public.append(r.path)
    assert public == ["/health"]


# D7 token not configured -> 500, like every other bearer route (app/auth.py:11-15)
def test_d7_token_unset_500(c, monkeypatch):
    monkeypatch.delenv("MAGNETO_API_TOKEN")
    r = c.get("/openapi.json", headers={"Authorization": "Bearer x"})
    assert r.status_code == 500 and r.json() == {"detail": "MAGNETO_API_TOKEN is not configured"}


# D8 FastAPI's own schema/docs URLs are off
def test_d8_app_urls_off():
    assert api.app.openapi_url is None and api.app.docs_url is None and api.app.redoc_url is None


# D9 version 0.117.0 on the one constructor line; pyproject.toml stays 0.11.0
def test_d9_version_0_111_0():
    assert 'version="' + api.app.version + '"' in (ROOT / "app/main.py").read_text(encoding="utf-8")
    lines = (ROOT / "app/main.py").read_text().splitlines()
    assert lines.count('app = FastAPI(title="magneto-api", version="' + api.app.version + '", lifespan=lifespan, '
                       'openapi_url=None, docs_url=None, redoc_url=None)') == 1
    assert re.search(r'^version = "0\.11\.0"$', (ROOT / "pyproject.toml").read_text(), re.M)
