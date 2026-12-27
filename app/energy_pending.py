"""v1.134 - GET /telemetry/mystique/energy/pending.

Pure builder plus one locked getter. Copies the in-memory confirm-before-accept
candidate and accepted last_live_wh under the existing mqtt_cache lock; shaping
runs after release. Read-only: never expires, clears, or mutates pending state.
"""
from __future__ import annotations

from app import mqtt_cache as mc

TOP_KEYS = (
    "schema_version",
    "pending",
    "meter_masked",
    "accepted_last_wh",
    "base_wh",
    "latest_wh",
    "delta_from_accepted_wh",
    "direction",
    "count",
    "confirm_min_count",
    "confirm_min_span_s",
    "carry_over_s",
    "first_t",
    "last_t",
    "span_s",
    "age_s",
    "idle_s",
    "confirm_span_remaining_s",
    "expire_remaining_s",
    "expired",
)


def build_energy_pending(
    pending_base_wh,
    pending_wh,
    pending_first_t,
    pending_last_t,
    pending_count,
    accepted_last_wh,
    now_wall,
    confirm_min_count,
    confirm_min_span_s,
    carry_over_s,
):
    """Shape the pending-energy snapshot. ``now_wall`` is supplied by the caller."""
    confirm_min_count = int(confirm_min_count)
    confirm_min_span_s = float(confirm_min_span_s)
    carry_over_s = float(carry_over_s)
    now_wall = float(now_wall)
    pending = (
        pending_base_wh is not None
        and pending_wh is not None
        and pending_first_t is not None
        and pending_last_t is not None
        and int(pending_count) > 0
    )
    if not pending:
        return {
            "schema_version": 1,
            "pending": False,
            "meter_masked": False,
            "accepted_last_wh": accepted_last_wh,
            "base_wh": None,
            "latest_wh": None,
            "delta_from_accepted_wh": None,
            "direction": None,
            "count": 0,
            "confirm_min_count": confirm_min_count,
            "confirm_min_span_s": confirm_min_span_s,
            "carry_over_s": carry_over_s,
            "first_t": None,
            "last_t": None,
            "span_s": None,
            "age_s": None,
            "idle_s": None,
            "confirm_span_remaining_s": None,
            "expire_remaining_s": None,
            "expired": False,
        }

    base_wh = int(pending_base_wh)
    latest_wh = int(pending_wh)
    first_t = float(pending_first_t)
    last_t = float(pending_last_t)
    count = int(pending_count)
    meter_masked = accepted_last_wh is not None
    if accepted_last_wh is None:
        delta = None
        direction = None
    else:
        delta = base_wh - int(accepted_last_wh)
        if delta > 0:
            direction = "up"
        elif delta < 0:
            direction = "down"
        else:
            direction = "flat"
    age_raw = max(0.0, now_wall - first_t)
    idle_raw = max(0.0, now_wall - last_t)
    return {
        "schema_version": 1,
        "pending": True,
        "meter_masked": meter_masked,
        "accepted_last_wh": accepted_last_wh,
        "base_wh": base_wh,
        "latest_wh": latest_wh,
        "delta_from_accepted_wh": delta,
        "direction": direction,
        "count": count,
        "confirm_min_count": confirm_min_count,
        "confirm_min_span_s": confirm_min_span_s,
        "carry_over_s": carry_over_s,
        "first_t": round(first_t, 3),
        "last_t": round(last_t, 3),
        "span_s": round(max(0.0, last_t - first_t), 3),
        "age_s": round(age_raw, 3),
        "idle_s": round(idle_raw, 3),
        "confirm_span_remaining_s": round(max(0.0, confirm_min_span_s - age_raw), 3),
        "expire_remaining_s": round(max(0.0, carry_over_s - idle_raw), 3),
        "expired": (now_wall - last_t) >= carry_over_s,
    }


async def get_energy_pending_snapshot():
    """One lock-consistent copy of pending scalars, then pure shaping."""
    from app import energy_today as et

    async with mc._lock:  # exactly one; copies are sync; no Await inside
        pending_base_wh = et._pending_base_wh
        pending_wh = et._pending_wh
        pending_first_t = et._pending_first_t
        pending_last_t = et._pending_last_t
        pending_count = int(et._pending_count)
        st = et._state
        accepted_last_wh = (
            None if st is None or st.last_live_wh is None else int(st.last_live_wh)
        )
        now_wall = float(et.wall_time())
        confirm_min_count = et.CONFIRM_MIN_COUNT
        confirm_min_span_s = et.CONFIRM_MIN_SPAN_S
        carry_over_s = et.CARRY_OVER_S
    return build_energy_pending(
        pending_base_wh,
        pending_wh,
        pending_first_t,
        pending_last_t,
        pending_count,
        accepted_last_wh,
        now_wall,
        confirm_min_count,
        confirm_min_span_s,
        carry_over_s,
    )
