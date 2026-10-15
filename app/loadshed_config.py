"""v0.98a load-shed DRY-RUN config: MAGNETO_LOADSHED mode + local priority table.

Stdlib only. Never decides anything; pure parsing. Defaults: mode off, table
/etc/magneto-loadshed.json. Only "off" and "dryrun" are accepted; anything else is
treated as off (config_error "bad_mode") so the monitoring gateway never crash-loops
on a typo and no value can mean "live" (there is no live code).
"""
from __future__ import annotations

import json
import math
import os

MODE_ENV = "MAGNETO_LOADSHED"
TABLE_ENV = "MAGNETO_LOADSHED_TABLE"
DEFAULT_TABLE_PATH = "/etc/magneto-loadshed.json"
K_KEYS: tuple[str, ...] = ("k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9")

# v0.92 trigger (magneto-web lib/nearlimit.mjs:5-10; desktop src/nearlimit.js:9-13)
WARN_W = 3105.0
CLEAR_W = 2760.0
HOLD_S = 10.0
CLEAR_HOLD_S = 60.0
MAX_GAP_S = 6.0
S_RAISE_POLLS = 2
# v0.98 paper defaults (Helder ACCEPT)
SETTLE_S = 15.0
RESTORE_COOLDOWN_S = 120.0
MAX_SHEDS_PER_HOUR = 6
FLAP_WINDOW_S = 3600.0
# v0.90 power TTL fallback when MAGNETO_POWER_STALE_TTL_S disables staleness (<= 0)
POWER_TTL_FALLBACK_S = 12.0


def parse_mode(raw: str | None) -> tuple[str, str | None]:
    """-> (mode, config_error). Unset/blank/off -> off; dryrun -> dryrun; else off + bad_mode."""
    if raw is None:
        return "off", None
    v = raw.strip().lower()
    if v in ("", "off"):
        return "off", None
    if v == "dryrun":
        return "dryrun", None
    return "off", "bad_mode"


def _int_ge0(x: object) -> bool:
    return (
        isinstance(x, int)
        and not isinstance(x, bool)
        and x >= 0
    ) or (isinstance(x, float) and math.isfinite(x) and x >= 0 and float(x).is_integer())


def validate_table(data: object) -> tuple[tuple[dict, ...], str | None]:
    """-> (entries sorted by shed_order, error). Any error -> ((), "bad_table")."""
    if not isinstance(data, dict) or data.get("version") != 1:
        return (), "bad_table"
    entries = data.get("entries")
    if not isinstance(entries, list):
        return (), "bad_table"
    out: list[dict] = []
    seen_k: set[str] = set()
    seen_order: set[int] = set()
    seen_slot: set[int] = set()
    for e in entries:
        if not isinstance(e, dict):
            return (), "bad_table"
        k = e.get("k")
        slot = e.get("slot")
        order = e.get("shed_order")
        ns = e.get("never_shed", False)
        if k not in K_KEYS or k in seen_k:
            return (), "bad_table"
        if not _int_ge0(slot) or int(slot) < 1 or int(slot) in seen_slot:
            return (), "bad_table"
        if not isinstance(ns, bool):
            return (), "bad_table"
        if not ns:
            if not _int_ge0(order) or int(order) < 1 or int(order) in seen_order:
                return (), "bad_table"
            seen_order.add(int(order))
        for f in ("min_off_s", "min_on_s"):
            if not _int_ge0(e.get(f, 0)):
                return (), "bad_table"
        label = e.get("label", "")
        if not isinstance(label, str):
            return (), "bad_table"
        seen_k.add(k)
        seen_slot.add(int(slot))
        out.append(
            {
                "slot": int(slot),
                "k": k,
                "label": label,
                "shed_order": int(order) if not ns else None,
                "min_off_s": int(e.get("min_off_s", 0)),
                "min_on_s": int(e.get("min_on_s", 0)),
                "never_shed": ns,
            }
        )
    sheddable = sorted((e for e in out if not e["never_shed"]), key=lambda e: e["shed_order"])
    return tuple(sheddable), None


def load_table(path: str) -> tuple[tuple[dict, ...], str | None]:
    """Missing file -> ((), None) (never decides). Unreadable/invalid -> ((), bad_table)."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except FileNotFoundError:
        return (), None
    except (OSError, ValueError):
        return (), "bad_table"
    return validate_table(data)


def read_env() -> tuple[str, str | None, str]:
    """-> (mode, mode_error, table_path) from the environment."""
    mode, err = parse_mode(os.environ.get(MODE_ENV))
    path = os.environ.get(TABLE_ENV, "").strip() or DEFAULT_TABLE_PATH
    return mode, err, path
