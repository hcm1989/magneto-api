"""v1.80 — GET /state/persist: read-only saver counters (paper /workspace/v180-api-readonly/paper-r1.2.md).

Fail-on-main at 546e8c4e: route 404 and app.state_persist.saver_stats absent (behavioural).
r1.2 (Helder Q7): a successful write clears last_error / last_error_t; writes_failed stays cumulative.
Counters move only through the real save_payload / state_worker path; the GET never writes.
"""
from __future__ import annotations

import asyncio
import json
import os

import pytest

os.environ.setdefault("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
os.environ.setdefault("MAGNETO_TZ", "Europe/Lisbon")
os.environ.setdefault("MAGNETO_TEST_FAST", "1")

from fastapi.testclient import TestClient

from app import mqtt_cache as mc
from app import state_persist as sp
from app.main import app

TOKEN = "ci-dummy-token-not-a-secret"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
PATH = "/state/persist"
KEYS = {
    "enabled", "interval_s", "writes_ok", "writes_failed", "skipped_unchanged",
    "bytes_last", "bytes_total", "last_write_t", "last_write_age_s", "last_error", "last_error_t",
}


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_TEST_FAST", "1")
    monkeypatch.delenv("MAGNETO_STATE_PATH", raising=False)
    mc.reset_for_tests()
    sp.reset_fingerprint()
    yield
    mc.reset_for_tests()
    sp.reset_fingerprint()


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def _get(client):
    r = client.get(PATH, headers=AUTH)
    assert r.status_code == 200, r.text
    return r.json()


def test_s1_auth_same_as_every_get(client):
    assert client.get(PATH).status_code == 401
    assert client.get(PATH, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(PATH, headers=AUTH).status_code == 200


def test_s2_exact_shape_when_disabled(client):
    b = _get(client)
    assert set(b) == KEYS
    assert b == {
        "enabled": False, "interval_s": 60.0, "writes_ok": 0, "writes_failed": 0,
        "skipped_unchanged": 0, "bytes_last": None, "bytes_total": 0, "last_write_t": None,
        "last_write_age_s": None, "last_error": None, "last_error_t": None,
    }


def test_s3_counts_real_writes_and_bytes_match_file(client, tmp_path, monkeypatch):
    f = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(f))
    clock = iter([1_800_000_000.0, 1_800_000_060.0])
    monkeypatch.setattr(sp.time, "time", lambda: next(clock))
    assert asyncio.run(sp.save_payload(f, {"leaves": {}})) is True
    assert asyncio.run(sp.save_payload(f, {"leaves": {}})) is True  # same body, new saved_at
    monkeypatch.undo()
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(f))
    b = _get(client)
    assert b["enabled"] is True
    assert b["writes_ok"] == 2 and b["writes_failed"] == 0
    # saved_at is inside the fingerprint (state_persist.py:133-135): unchanged content still writes
    assert b["skipped_unchanged"] == 0
    assert b["bytes_last"] == f.stat().st_size
    assert b["bytes_total"] == 2 * f.stat().st_size
    assert b["last_write_t"] == 1_800_000_060.0
    assert isinstance(b["last_write_age_s"], float) and b["last_write_age_s"] >= 0.0


def test_s4_skip_path_counted_when_fingerprint_equal(client, tmp_path, monkeypatch):
    f = tmp_path / "state.json"
    monkeypatch.setattr(sp.time, "time", lambda: 1_800_000_000.0)  # frozen: same saved_at
    assert asyncio.run(sp.save_payload(f, {"leaves": {}})) is True
    assert asyncio.run(sp.save_payload(f, {"leaves": {}})) is False
    monkeypatch.undo()
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    b = _get(client)
    assert (b["writes_ok"], b["skipped_unchanged"]) == (1, 1)


def test_s5_failure_counted_without_path_or_message(client, tmp_path, monkeypatch):
    blocker = tmp_path / "not-a-dir-zq7"
    blocker.write_text("x")
    bad = blocker / "state.json"  # parent is a file -> mkdir/mkstemp fails
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(bad))
    assert asyncio.run(sp.save_payload(bad, {"leaves": {}})) is False
    r = client.get(PATH, headers=AUTH)
    b = r.json()
    assert b["writes_failed"] == 1 and b["writes_ok"] == 0
    assert isinstance(b["last_error"], str) and b["last_error"].isidentifier()
    assert isinstance(b["last_error_t"], float)
    assert "not-a-dir-zq7" not in r.text and str(tmp_path) not in r.text
    assert blocker.read_text() == "x"
    # r1.2 (Q7): the next successful write clears last_error / last_error_t (r1.1 kept them: sticky)
    good = tmp_path / "ok" / "state.json"
    assert asyncio.run(sp.save_payload(good, {"leaves": {}})) is True
    b2 = _get(client)
    assert b2["writes_ok"] == 1 and b2["writes_failed"] == 1  # writes_failed stays cumulative
    assert (b2["last_error"], b2["last_error_t"]) == (None, None)
    assert isinstance(b2["last_write_t"], float)


def test_s6_real_state_worker_path(tmp_path, monkeypatch):
    f = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(f))

    async def run():
        stop = asyncio.Event()
        task = asyncio.create_task(mc.state_worker(stop))  # 0.05 s interval under MAGNETO_TEST_FAST
        for _ in range(100):
            await asyncio.sleep(0.02)
            if sp.saver_stats()["writes_ok"] >= 2:
                break
        stop.set()
        await asyncio.wait_for(task, 2.0)

    asyncio.run(run())
    with TestClient(app) as c:
        b = _get(c)
        size = f.stat().st_size  # read before lifespan exit: the shutdown flush is not counted
    assert b["writes_ok"] >= 2
    assert b["bytes_last"] == size
    assert json.loads(f.read_text())["schema_version"] == 1


def test_s7_get_is_observe_only(client, tmp_path, monkeypatch):
    f = tmp_path / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(f))
    a = _get(client)
    b = _get(client)
    assert not f.exists()  # the GET never triggers a save
    a.pop("last_write_age_s"), b.pop("last_write_age_s")
    assert a == b
    assert client.post(PATH, headers=AUTH).status_code == 405


def test_s8_no_token_path_or_env_in_body(client, tmp_path, monkeypatch):
    f = tmp_path / "hiddendir-k9" / "state.json"
    monkeypatch.setenv("MAGNETO_STATE_PATH", str(f))
    asyncio.run(sp.save_payload(f, {"leaves": {}}))
    r = client.get(PATH, headers=AUTH)
    assert r.status_code == 200 and r.json()["writes_ok"] == 1
    text = r.text
    for needle in (TOKEN, "hiddendir-k9", str(tmp_path), "MAGNETO", "Bearer", "/"):
        assert needle not in text, needle


def test_s9_openapi_lists_get_only_no_params(client):
    o = client.get("/openapi.json", headers=AUTH).json()
    assert list(o["paths"][PATH]) == ["get"]
    ingest = o["paths"]["/telemetry/mystique/ingest"]["get"]
    assert o["paths"][PATH]["get"]["parameters"] == ingest["parameters"]  # the auth header only


def test_s10_fail_success_clear_sequence(client, tmp_path, monkeypatch):
    """r1.2 (Q7): fail sets, success clears, fail sets again with a new time; writes_failed cumulative."""
    blocker = tmp_path / "blk"
    blocker.write_text("x")
    bad = blocker / "state.json"
    good = tmp_path / "ok" / "state.json"
    ticks = iter(range(10_000))
    monkeypatch.setattr(sp.time, "time", lambda: 1_800_000_000.0 + 60.0 * next(ticks))  # strictly rising
    seen = []
    for path, ok in ((bad, False), (good, True), (bad, False), (good, True)):
        assert asyncio.run(sp.save_payload(path, {"leaves": {}})) is ok
        s = sp.saver_stats()
        seen.append((s["writes_ok"], s["writes_failed"], s["last_error"] is None, s["last_error_t"], s["last_write_t"]))
    monkeypatch.undo()
    monkeypatch.setenv("MAGNETO_API_TOKEN", TOKEN)
    assert [x[:3] for x in seen] == [(0, 1, False), (1, 1, True), (1, 2, False), (2, 2, True)]
    assert seen[0][3] is not None and seen[2][3] is not None and seen[2][3] > seen[0][3]
    assert seen[1][3] is None and seen[3][3] is None
    assert seen[3][4] > seen[1][4]
    b = _get(client)
    assert (b["writes_ok"], b["writes_failed"], b["last_error"], b["last_error_t"]) == (2, 2, None, None)
