"""v1.36 R3 — POST /control/sabretooth/relays/{id} behind ENABLE_RELAYS (default 0).

Behavioural tests against a RecordingPublisher (exact topic/payload/qos/retain) and the HTTP
surface. Fail on main: 404 on the route, no module, ENABLE_RELAYS never read. Flag-off proof:
publisher.calls stays empty. Never talks to the Pi or a real broker.
"""
from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import httpx
import pytest

import app.main as api
import app.mqtt_cache as mc

rc = pytest.importorskip("app.relay_command", reason="v1.36 module absent on main")

TOKEN = os.environ["MAGNETO_API_TOKEN"]
CTRL = "ci-control-token-not-a-secret"
H = {"Authorization": f"Bearer {CTRL}"}
READ_H = {"Authorization": f"Bearer {TOKEN}"}
P = "/control/sabretooth/relays/{rid}"


@pytest.fixture(autouse=True)
def pub(monkeypatch, tmp_path):
    monkeypatch.setenv("MAGNETO_LINK_GRACE_S", "15")
    monkeypatch.setenv("MAGNETO_API_CONTROL_TOKEN", CTRL)
    monkeypatch.setenv("ENABLE_RELAYS", "0")  # default off unless a test flips it
    monkeypatch.setenv("MAGNETO_RELAY_AUDIT_PATH", str(tmp_path / "audit.jsonl"))
    monkeypatch.delenv("MAGNETO_RELAY_EXCLUDE", raising=False)
    mc.reset_for_tests()
    rc.reset_for_tests()
    pub = rc.RecordingPublisher()
    rc.set_publisher_for_tests(pub)
    yield pub
    rc.set_publisher_for_tests(None)
    mc.reset_for_tests()
    rc.reset_for_tests()


def _snap(**kw):
    box = kw.pop("box", {"mode": "auto", "manual": "OFF", "auto": "ON", "stale": False})
    return {
        "status": kw.pop("status", "online"),
        "status_link_down": kw.pop("link_down", False),
        "echo_only_arming_unconfirmed": True,
        "box_mode": box,
        "relays": [],
        **kw,
    }


async def _post(rid, state, headers=H):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://t") as c:
        return await c.post(P.format(rid=rid), json={"state": state}, headers=headers)


# ---- pure gate / flag-off -----------------------------------------------------------

def test_flag_off_never_publishes(pub):
    async def go():
        code, body = await rc.command_relay("03", "ON", snapshot=_snap(), publisher=pub)
        assert code == 503 and body["reason"] == "relays_disabled" and body["result"] == "refused"
        assert pub.calls == []
    asyncio.run(go())


def test_flag_off_http(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "0")
    r = asyncio.run(_post("03", "ON"))
    assert r.status_code == 503
    assert r.json()["reason"] == "relays_disabled"
    assert pub.calls == []


def test_enable_relays_default_is_off_when_unset(pub, monkeypatch):
    """Mutation guard: ENABLE_RELAYS must default to 0 when the env key is absent."""
    monkeypatch.delenv("ENABLE_RELAYS", raising=False)
    r = asyncio.run(_post("03", "ON"))
    assert r.status_code == 503
    assert r.json()["reason"] == "relays_disabled"
    assert pub.calls == []


def test_happy_path_exact_publish(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    async def go():
        code, body = await rc.command_relay("03", "OFF", snapshot=_snap(), publisher=pub)
        assert code == 200
        assert body["result"] == "sent"
        assert body["echo_only_arming_unconfirmed"] is True
        assert "confirmed" not in body["result"]
        assert pub.calls == [{
            "topic": "qe/asteroid-m/sabretooth/relay/03/set",
            "payload": "OFF", "qos": 1, "retain": False, "id": "03",
        }]
    asyncio.run(go())


def test_kb_00_rejected(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    async def go():
        code, body = await rc.command_relay("00", "ON", snapshot=_snap(), publisher=pub)
        assert code == 404 and body["reason"] == "unknown_or_excluded_id"
        assert pub.calls == []
    asyncio.run(go())


def test_unknown_id_rejected(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    for rid in ("99", "16", "ab", ""):
        code, body = asyncio.run(rc.command_relay(rid, "ON", snapshot=_snap(), publisher=pub))
        assert code == 404, rid
    assert pub.calls == []


def test_k2_excluded_by_default(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    code, body = asyncio.run(rc.command_relay("02", "ON", snapshot=_snap(), publisher=pub))
    assert code == 403 and body["reason"] == "circuit_excluded"
    assert pub.calls == []


@pytest.mark.parametrize("mode,stale", [
    ("manual", False), ("invalid", False), ("unknown", False), ("auto", True),
])
def test_box_mode_blocks(pub, monkeypatch, mode, stale):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    snap = _snap(box={"mode": mode, "manual": "ON", "auto": "OFF", "stale": stale})
    code, body = asyncio.run(rc.command_relay("03", "ON", snapshot=snap, publisher=pub))
    assert code == 409 and body["reason"] == "box_mode_blocks"
    assert pub.calls == []


def test_link_down_refused(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    code, body = asyncio.run(rc.command_relay("03", "ON", snapshot=_snap(status="offline"), publisher=pub))
    assert code == 504 and body["reason"] == "link_down_or_offline"
    code2, _ = asyncio.run(rc.command_relay("03", "ON", snapshot=_snap(link_down=True), publisher=pub))
    assert code2 == 504
    assert pub.calls == []


def test_invalid_state(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    code, body = asyncio.run(rc.command_relay("03", "on", snapshot=_snap(), publisher=pub))
    assert code == 422 and body["reason"] == "invalid_state"
    assert pub.calls == []


def test_rate_limit_interval(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    t0 = 1_000_000.0
    async def go():
        c1, _ = await rc.command_relay("05", "ON", snapshot=_snap(), publisher=pub, now=t0)
        c2, b2 = await rc.command_relay("05", "OFF", snapshot=_snap(), publisher=pub, now=t0 + 0.5)
        assert c1 == 200 and c2 == 429 and b2["reason"] == "rate_limited_interval"
        assert len(pub.calls) == 1
        c3, _ = await rc.command_relay("05", "OFF", snapshot=_snap(), publisher=pub, now=t0 + 2.1)
        assert c3 == 200 and len(pub.calls) == 2
    asyncio.run(go())


def test_audit_written(pub, monkeypatch, tmp_path):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    path = Path(os.environ["MAGNETO_RELAY_AUDIT_PATH"])
    asyncio.run(rc.command_relay("07", "ON", snapshot=_snap(), publisher=pub))
    asyncio.run(rc.command_relay("00", "ON", snapshot=_snap(), publisher=pub))
    lines = path.read_text().strip().splitlines()
    assert len(lines) == 2
    assert '"result":"sent"' in lines[0] and '"published":true' in lines[0]
    assert '"result":"refused"' in lines[1] and "token" not in lines[1].lower()
    assert "password" not in path.read_text().lower()


def test_http_happy_and_auth(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    async def fake_snap():
        return _snap()
    monkeypatch.setattr(mc, "get_relays_snapshot", fake_snap)
    r = asyncio.run(_post("08", "ON"))
    assert r.status_code == 200 and r.json()["result"] == "sent"
    assert pub.calls[0]["topic"].endswith("/08/set") and pub.calls[0]["retain"] is False
    bad = asyncio.run(_post("08", "OFF", headers=READ_H))
    assert bad.status_code == 401
    assert len(pub.calls) == 1


def test_never_returns_confirmed(pub, monkeypatch):
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    _, body = asyncio.run(rc.command_relay("10", "ON", snapshot=_snap(), publisher=pub))
    assert body["result"] == "sent"
    assert body.get("echo_only_arming_unconfirmed") is True
    assert "confirmed" not in body.values()


def test_version_bumped_pyproject_untouched():
    import re
    root = Path(__file__).resolve().parents[1]
    assert 'version="' + api.app.version + '"' in Path(__file__).resolve().parents[1].joinpath("app/main.py").read_text(encoding="utf-8")
    assert re.search(r'^version = "0\.11\.0"$', (root / "pyproject.toml").read_text(), re.M)


def test_subscribe_only_client_untouched():
    """Read path still cannot publish; control uses a separate publisher module."""
    from app.mqtt_subscribe_only import SubscribeOnlyClient
    c = SubscribeOnlyClient(factory=lambda **k: None, allowed_topics=("a/b",))
    with pytest.raises(AttributeError):
        getattr(c, "publish")


def test_commandable_ids_exclude_kb():
    assert "00" not in rc.COMMANDABLE_IDS
    assert rc.COMMANDABLE_IDS[0] == "01" and rc.COMMANDABLE_IDS[-1] == "15"
    assert len(rc.COMMANDABLE_IDS) == 15


def test_openapi_has_control_path():
    paths = api.app.openapi()["paths"]
    assert "/control/sabretooth/relays/{rid}" in paths
    assert paths["/control/sabretooth/relays/{rid}"].get("post")


def test_post_kb_00_never_reaches_publisher(pub, monkeypatch):
    """Guard gap (a): POST .../relays/00 must 404 and leave RecordingPublisher empty."""
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    # Even with a live-looking snapshot, KB is rejected before publish.
    import app.mqtt_cache as mc

    async def fake_snap():
        return _snap()

    monkeypatch.setattr(mc, "get_relays_snapshot", fake_snap)
    r = asyncio.run(_post("00", "ON"))
    assert r.status_code == 404
    assert r.json()["reason"] == "unknown_or_excluded_id"
    assert pub.calls == []


def test_every_publish_retain_false_qos_1(pub, monkeypatch):
    """Guard gap (b): every publisher call has retain is False and qos == 1."""
    monkeypatch.setenv("ENABLE_RELAYS", "1")

    async def go():
        for rid, state in (("01", "ON"), ("03", "OFF"), ("15", "ON")):
            code, _ = await rc.command_relay(rid, state, snapshot=_snap(), publisher=pub)
            assert code == 200
        assert pub.calls
        for c in pub.calls:
            assert c["retain"] is False
            assert c["qos"] == 1
            assert c["payload"] in ("ON", "OFF")

    asyncio.run(go())


def test_publisher_client_id_clean_session_no_will():
    """One-shot publisher: distinct id from SubscribeOnlyClient, clean_session, no Will."""
    kw = rc.relay_publisher_client_kwargs()
    assert kw["identifier"] == rc.RELAY_CMD_CLIENT_ID
    assert kw["identifier"] != rc.SUBSCRIBE_CLIENT_ID
    assert kw["identifier"] == "magneto-api-relay-cmd"
    assert rc.SUBSCRIBE_CLIENT_ID == "magneto-api"
    assert kw["clean_session"] is True
    assert "will" not in kw


def test_audit_source_never_contains_token(pub, monkeypatch, tmp_path):
    """Audit 'source' is a client label/IP; never a token fragment. 'target' is the payload."""
    monkeypatch.setenv("ENABLE_RELAYS", "1")
    monkeypatch.setenv("MAGNETO_RELAY_AUDIT_PATH", str(tmp_path / "audit.jsonl"))
    import json
    import app.mqtt_cache as mc

    asyncio.run(
        rc.command_relay(
            "05", "OFF", snapshot=_snap(), publisher=pub, source="lan:192.168.68.50"
        )
    )

    async def fake_snap():
        return _snap()

    monkeypatch.setattr(mc, "get_relays_snapshot", fake_snap)
    r = asyncio.run(_post("06", "ON"))
    assert r.status_code == 200
    raw = (tmp_path / "audit.jsonl").read_text()
    assert CTRL not in raw
    assert TOKEN not in raw
    assert "Bearer" not in raw
    assert "ci-control-token" not in raw
    assert "ci-dummy-token" not in raw
    for line in raw.strip().splitlines():
        e = json.loads(line)
        assert "token" not in e.get("source", "").lower()
        assert e["source"].startswith("lan:")
        if e.get("result") == "sent":
            assert e["target"] in ("ON", "OFF")
