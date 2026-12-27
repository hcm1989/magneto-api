"""v1.131 - read-only load-shed DRY-RUN priority table (already-loaded Engine.table).

Pure builder plus one locked getter. No file I/O of its own, no engine tick, no MQTT
imports beyond app.mqtt_cache. The getter copies Engine.table and held_reason under
the existing mqtt_cache lock; shaping runs after release on those copies.
"""
from __future__ import annotations

from app import mqtt_cache as mc

TOP_KEYS = ("mode", "config_error", "table_n", "held_reason", "dryrun", "entries")
ENTRY_KEYS = ("shed_order", "slot", "k", "label", "min_off_s", "min_on_s")


def build_loadshed_dryrun_table(mode, config_error, table_n, held_reason, table):
    """Shape the loaded table. Input ``table`` is left unchanged.

    ``mode != "dryrun"`` always yields ``entries: []``. Sheddable entries are
    emitted in ascending ``shed_order``. ``never_shed`` is not served.
    """
    entries: list[dict[str, object]] = []
    if mode == "dryrun":
        rows = [dict(e) for e in table]
        rows.sort(key=lambda e: int(e["shed_order"]))
        for e in rows:
            entries.append(
                {
                    "shed_order": int(e["shed_order"]),
                    "slot": int(e["slot"]),
                    "k": e["k"],
                    "label": e.get("label", ""),
                    "min_off_s": int(e.get("min_off_s", 0)),
                    "min_on_s": int(e.get("min_on_s", 0)),
                }
            )
    return {
        "mode": mode,
        "config_error": config_error,
        "table_n": table_n,
        "held_reason": held_reason,
        "dryrun": True,
        "entries": entries,
    }


async def get_loadshed_dryrun_table():
    """One lock-consistent copy of the loaded engine table, then pure shaping."""
    async with mc._lock:  # exactly one; refresh + copy are sync; no Await inside
        eng = mc._loadshed_engine()
        mode, err, n = mc._ls_mode, mc._ls_error, mc._ls_table_n
        if eng is None:
            table, held = (), None
        else:
            table = tuple(dict(e) for e in eng.table)
            held = eng.held_reason
    return build_loadshed_dryrun_table(mode, err, n, held, table)
