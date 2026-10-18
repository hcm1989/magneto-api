"""v0.98a ZERO publish path — static + wrapper proofs (proof 4, the fake-broker PUBLISH
count during a full replay, lives in test_loadshed_worker.py).

1. AST: no `publish` / `will` attribute, name or keyword anywhere in app/; loadshed modules
   import stdlib + app.loadshed_config only; aiomqtt.Client is only ever a `factory=`.
2. grep: \\.publish\\(|will=|relay/|/set\\b|ENABLE_RELAYS -> 0 hits in app/ (also a CI step).
3. SubscribeOnlyClient: publish & friends raise; Last Will and wildcard/unlisted topics
   refused; mqtt_worker enters only SubscribeOnlyClient.
"""
from __future__ import annotations

import ast
import asyncio
import pathlib
import re

import pytest

APP = pathlib.Path(__file__).resolve().parents[1] / "app"
FORBIDDEN_NAMES = {"publish", "_publish", "will", "Will", "will_set", "publish_multiple",
                   "single", "multiple"}
# v1.27: relay/NN/state (read-only, exact) is allowed; relay wildcards, any /set, publish, Will, ENABLE_RELAYS are not
GREP = re.compile(r"\.publish\(|will=|relay/(\+|#)|/set\b|ENABLE_RELAYS", re.IGNORECASE)
RELAY_OK = re.compile(r"relay/(\d\d|\{rid\})?/state$")  # f-string folds to relay//state
STDLIB_OK = {"__future__", "collections", "dataclasses", "json", "math", "os"}
# v0.100: the summary also needs day maths (stdlib only); same app rule (loadshed_config only)
STDLIB_OK_SUMMARY = STDLIB_OK | {"datetime", "logging", "re", "zoneinfo"}


def _trees():
    files = sorted(APP.glob("*.py"))
    assert len(files) >= 10
    return [(f, ast.parse(f.read_text(encoding="utf-8"), filename=str(f))) for f in files]


def test_ast_no_publish_or_will_anywhere_in_app():
    hits = []
    for f, tree in _trees():
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in FORBIDDEN_NAMES:
                hits.append((f.name, node.lineno, node.attr))
            elif isinstance(node, ast.Name) and node.id in FORBIDDEN_NAMES:
                hits.append((f.name, node.lineno, node.id))
            elif isinstance(node, ast.keyword) and node.arg in ("will",):
                hits.append((f.name, node.lineno, "will="))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in FORBIDDEN_NAMES:
                hits.append((f.name, node.lineno, node.name))
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                mod = getattr(node, "module", None) or ""
                names = [a.name for a in node.names]
                if "paho" in mod or any("paho" in n for n in names):
                    hits.append((f.name, node.lineno, "paho import"))
                if any(n in FORBIDDEN_NAMES for n in names):
                    hits.append((f.name, node.lineno, "import publish"))
    assert hits == []


@pytest.mark.parametrize("name", ["loadshed.py", "loadshed_config.py", "loadshed_summary.py"])
def test_ast_loadshed_imports_stdlib_only(name):
    tree = ast.parse((APP / name).read_text(encoding="utf-8"))
    mods = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods += [a.name.split(".")[0] for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            mods.append(node.module or "")
            if node.module == "app":
                assert [a.name for a in node.names] == ["loadshed_config"]
    assert mods, "no imports parsed"
    ok = STDLIB_OK_SUMMARY if name == "loadshed_summary.py" else STDLIB_OK
    for m in mods:
        assert m in ok or m == "app", m


def test_ast_aiomqtt_client_only_as_factory():
    tree = ast.parse((APP / "mqtt_cache.py").read_text(encoding="utf-8"))
    uses = []
    parents = {}
    for node in ast.walk(tree):
        for ch in ast.iter_child_nodes(node):
            parents[ch] = node
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "aiomqtt":
            p = parents.get(node)
            uses.append((node.attr, type(p).__name__, getattr(p, "arg", None)))
    assert uses == [("Client", "keyword", "factory")], uses
    # the only `async with` client in mqtt_worker is SubscribeOnlyClient
    worker = next(n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == "mqtt_worker")
    ctx = [it.context_expr for n in ast.walk(worker) if isinstance(n, ast.AsyncWith) for it in n.items]
    assert len(ctx) == 1 and isinstance(ctx[0], ast.Call)
    assert isinstance(ctx[0].func, ast.Name) and ctx[0].func.id == "SubscribeOnlyClient"


def _fold(node):
    """Constant-fold str + str / f-strings so 'rel' + 'ay' cannot hide a topic."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        a, b = _fold(node.left), _fold(node.right)
        return a + b if a is not None and b is not None else (a or "") + (b or "")
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "" for v in node.values)
    return None


def test_ast_no_relay_or_set_string_even_when_split():
    hits = []
    for f, tree in _trees():
        # v1.27: a literal piece of an f-string is judged as part of its folded f-string
        inner = {id(v) for n in ast.walk(tree) if isinstance(n, ast.JoinedStr) for v in n.values}
        for node in ast.walk(tree):
            if id(node) in inner:
                continue
            if isinstance(node, (ast.Constant, ast.BinOp, ast.JoinedStr)):
                v = _fold(node)
                if v and ((re.search(r"relay/", v, re.I) and not RELAY_OK.search(v))
                          or re.search(r"relay/(\+|#)", v) or re.search(r"/set\b", v)
                          or "enable_relays" in v.lower()):
                    hits.append((f.name, node.lineno, v[:60]))
    assert hits == []


def test_grep_zero_hits_in_app():
    hits = []
    for f in sorted(APP.rglob("*.py")):
        for i, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            if GREP.search(line):
                hits.append(f"{f.name}:{i}: {line.strip()}")
    assert hits == []


# --- SubscribeOnlyClient -------------------------------------------------------------

class _Raw:
    """Stand-in for aiomqtt.Client that DOES have publish (must stay unreachable)."""

    calls: list = []

    def __init__(self, **kw):
        self.kw = kw

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def subscribe(self, topic, qos=1):
        _Raw.calls.append(("subscribe", topic, qos))

    async def publish(self, *a, **k):  # pragma: no cover - must never run
        _Raw.calls.append(("publish", a, k))

    @property
    def messages(self):
        return iter(())


def _so():
    from app.mqtt_subscribe_only import SubscribeOnlyClient
    return SubscribeOnlyClient


def test_wrapper_hides_publish_and_raw_client():
    c = _so()(factory=_Raw, allowed_topics=("qe/asteroid-m/mystique/power_w",), hostname="x")
    for name in ("publish", "will_set", "_client", "connect", "unsubscribe", "client"):
        with pytest.raises(AttributeError):
            getattr(c, name)
    with pytest.raises(AttributeError):
        c.publish = lambda *a: None  # noqa: B010
    assert not hasattr(c, "publish")
    assert set(n for n in dir(type(c)) if not n.startswith("_")) == {"messages", "subscribe"}


def test_wrapper_refuses_will_and_bad_topics():
    so = _so()
    with pytest.raises(ValueError):
        so(factory=_Raw, allowed_topics=("a/b",), will=object())
    with pytest.raises(ValueError):
        so(factory=_Raw, allowed_topics=("qe/asteroid-m/sabretooth/relay/+/set",))
    with pytest.raises(ValueError):
        so(factory=_Raw, allowed_topics=("#",))
    c = so(factory=_Raw, allowed_topics=("a/b",))

    async def go():
        async with c as cc:
            assert cc is c
            await cc.subscribe("a/b", qos=1)
            with pytest.raises(ValueError):
                await cc.subscribe("qe/asteroid-m/sabretooth/relay/00/set")

    _Raw.calls = []
    asyncio.run(go())
    assert _Raw.calls == [("subscribe", "a/b", 1)]


def test_worker_topics_have_no_relay_or_set():
    from app import mqtt_cache as mc

    assert all(t.startswith("qe/") for t in mc.TOPICS)
    assert not any(t.endswith("/set") or "+" in t or "#" in t for t in mc.TOPICS)
    assert all(RELAY_OK.search(t) for t in mc.TOPICS if "relay" in t)  # v1.27: only exact relay/NN/state
    assert len(mc.TOPICS) == 49  # v1.27: + 16 exact relay/NN/state (read-only)
