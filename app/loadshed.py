"""v0.98a load-shed DRY-RUN evaluator ("would shed" only). ZERO command path.

Pure and deterministic: no I/O, no clock, no network, no MQTT import. The caller
(app.mqtt_cache events tick) passes monotonic time and a snapshot of the existing
MQTT cache; this module only returns event dicts to append to the event log.

Rules (v0.98 paper, Helder ACCEPT + Benje tweak):
- Trigger = v0.92 near-limit, ported from magneto-web lib/nearlimit.mjs:28-95.
- Gates in order: no_table, link_down, sabretooth_offline, mode_manual/mode_unknown,
  power_stale. A failing gate = DO NOTHING: freeze the would-shed set, reset timers.
- One step at a time, SETTLE_S between steps, and a further step only while the
  latest reading is still >= WARN_W (latched band = hold); restore in reverse order after a
  fresh clear run, RESTORE_COOLDOWN_S apart, honouring min_off_s / min_on_s;
  at most MAX_SHEDS_PER_HOUR would-sheds per rolling hour (else held: flap_cap).
- "held" is emitted only when its reason changes (Benje); "ready" closes it.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from app import loadshed_config as cfg


def derive_mode(manual: str | None, auto: str | None) -> str:
    """Same as magneto-web lib/inputs.mjs:20-27 (missing counts as unknown here)."""
    if manual == "ON" and auto == "OFF":
        return "manual"
    if auto == "ON" and manual == "OFF":
        return "auto"
    return "unknown"


@dataclass
class Inputs:
    link_up: bool
    sabretooth_ok: bool
    manual: str | None
    auto: str | None
    power_fresh: bool
    voltage_v: float | None  # None unless LIVE within its TTL
    current_a: float | None
    k_inputs: dict[str, str | None] = field(default_factory=dict)


@dataclass
class _Trigger:
    raised: bool = False
    run_start: float | None = None
    low_start: float | None = None
    prev_t: float | None = None
    last_t: float | None = None
    last_w: float | None = None

    def reset(self) -> None:
        self.raised = False
        self.run_start = None
        self.low_start = None
        self.prev_t = None
        self.last_t = None
        self.last_w = None


class Engine:
    def __init__(self, table: tuple[dict, ...]) -> None:
        self.table = tuple(table)
        self.by_k = {e["k"]: e for e in self.table}
        self.trig = _Trigger()
        self.s_streak = 0
        self.s_raised = False
        self.s_last: float | None = None
        self.shed: list[str] = []  # would-shed set, in shed order
        self.shed_at: dict[str, float] = {}
        self.restored_at: dict[str, float] = {}
        self.last_shed_t: float | None = None
        self.last_restore_t: float | None = None
        self.shed_times: deque[float] = deque()
        self.held_reason: str | None = None
        self.gate = "boot"
        self.by: str | None = None
        self.value: float | None = None

    # --- trigger (incremental form of nearlimit.mjs scanPower) ---------------
    def on_power_sample(self, t: float, w: float) -> None:
        """Feed one LIVE power_w sample (monotonic t). A failing gate resets this on its tick."""
        tr = self.trig
        if not isinstance(w, (int, float)) or w != w or w < 0:
            tr.reset()
            return
        if tr.prev_t is not None and (t - tr.prev_t > cfg.MAX_GAP_S or t < tr.prev_t):
            tr.raised = False
            tr.run_start = None
            tr.low_start = None
        tr.prev_t = t
        tr.last_t = t
        tr.last_w = float(w)
        if w >= cfg.WARN_W:
            if tr.run_start is None:
                tr.run_start = t
            tr.low_start = None
            if t - tr.run_start >= cfg.HOLD_S:
                tr.raised = True
        else:
            tr.run_start = None
            if w < cfg.CLEAR_W:
                if tr.low_start is None:
                    tr.low_start = t
                if tr.raised and t - tr.low_start >= cfg.CLEAR_HOLD_S:
                    tr.raised = False
            else:
                tr.low_start = None

    def _reset_timers(self) -> None:
        self.trig.reset()
        self.s_streak = 0
        self.s_raised = False
        self.s_last = None

    def _gate(self, inp: Inputs) -> str:
        if not self.table:
            return "no_table"
        if not inp.link_up:
            return "link_down"
        if not inp.sabretooth_ok:
            return "sabretooth_offline"
        mode = derive_mode(inp.manual, inp.auto)
        if mode == "manual":
            return "mode_manual"
        if mode != "auto":
            return "mode_unknown"
        va_fresh = inp.voltage_v is not None and inp.current_a is not None
        if not inp.power_fresh and not va_fresh:
            return "power_stale"
        return "ok"

    def _held(self, reason: str) -> list[dict]:
        if self.held_reason == reason:
            return []  # Benje: dedupe consecutive identical reasons
        self.held_reason = reason
        return [{"state": "held", "reason": reason}]

    def _power_fresh_since(self, inp: Inputs, now: float) -> bool:
        tr = self.trig
        return inp.power_fresh and tr.prev_t is not None and now - tr.prev_t <= cfg.MAX_GAP_S

    def tick(self, inp: Inputs, now: float) -> list[dict]:
        """One evaluation at monotonic `now`. Returns event dicts (no t/key)."""
        gate = self._gate(inp)
        self.gate = gate
        if gate != "ok":
            self._reset_timers()
            self.by = None
            self.value = None
            return self._held(gate)
        out: list[dict] = []
        # S = V*I fallback (nearlimit.js:77-90): 2 consecutive fresh evaluations >= WARN
        va = None
        if inp.voltage_v is not None and inp.current_a is not None:
            if inp.voltage_v >= 0 and inp.current_a >= 0:
                va = inp.voltage_v * inp.current_a
        if va is None:
            self.s_streak = 0
            self.s_raised = False
        elif va >= cfg.WARN_W:
            self.s_streak += 1
            self.s_raised = self.s_raised or self.s_streak >= cfg.S_RAISE_POLLS
        else:
            self.s_streak = 0
            if va < cfg.CLEAR_W:
                self.s_raised = False
        self.s_last = va
        w_ok = self._power_fresh_since(inp, now)
        w_raised = w_ok and self.trig.raised
        if w_raised:
            self.by, self.value = "W", self.trig.last_w
        elif self.s_raised:
            self.by, self.value = "VA", va
        else:
            self.by, self.value = None, None
        raised = w_raised or self.s_raised
        while self.shed_times and now - self.shed_times[0] >= cfg.FLAP_WINDOW_S:
            self.shed_times.popleft()
        if raised:
            cand = self._shed_candidate(now)
            if cand is None:
                if self.held_reason is not None:
                    self.held_reason = None
                    out.append({"state": "ready"})
                return out
            if len(self.shed_times) >= cfg.MAX_SHEDS_PER_HOUR:
                return out + self._held("flap_cap")
            if self.held_reason is not None:
                self.held_reason = None
                out.append({"state": "ready"})
            if self.last_shed_t is not None and now - self.last_shed_t < cfg.SETTLE_S:
                return out
            if self.shed and not self._still_over(w_raised, va):
                return out  # re-check after the settle: next step only while still >= WARN
            e = self.by_k[cand]
            self.shed.append(cand)
            self.shed_at[cand] = now
            self.last_shed_t = now
            self.shed_times.append(now)
            held_s = None
            if self.by == "W" and self.trig.run_start is not None and self.trig.last_t is not None:
                held_s = round(self.trig.last_t - self.trig.run_start, 1)
            out.append(
                {
                    "state": "would_shed",
                    "k": cand,
                    "slot": e["slot"],
                    "by": self.by,
                    "w": round(float(self.value), 1) if self.value is not None else None,
                    "held_s": held_s,
                    "k_input": inp.k_inputs.get(cand),
                    "n_shed": len(self.shed),
                    "dryrun": True,
                }
            )
            return out
        if self.held_reason is not None:
            self.held_reason = None
            out.append({"state": "ready"})
        if not self.shed or not self._clear_run_ok(inp, now, va):
            return out
        if self.last_restore_t is not None and now - self.last_restore_t < cfg.RESTORE_COOLDOWN_S:
            return out
        if self.last_shed_t is not None and now - self.last_shed_t < cfg.SETTLE_S:
            return out
        k = self.shed[-1]  # reverse shed order
        e = self.by_k[k]
        off_s = now - self.shed_at[k]
        if off_s < e["min_off_s"]:
            return out
        self.shed.pop()
        self.restored_at[k] = now
        self.last_restore_t = now
        out.append(
            {
                "state": "would_restore",
                "k": k,
                "slot": e["slot"],
                "w": round(float(self.trig.last_w), 1) if self.trig.last_w is not None else None,
                "off_s": int(off_s),
                "k_input": inp.k_inputs.get(k),
                "n_shed": len(self.shed),
                "dryrun": True,
            }
        )
        return out

    def _still_over(self, w_raised: bool, va: float | None) -> bool:
        if w_raised and self.trig.last_w is not None and self.trig.last_w >= cfg.WARN_W:
            return True
        return self.s_raised and va is not None and va >= cfg.WARN_W

    def _shed_candidate(self, now: float) -> str | None:
        for e in self.table:
            k = e["k"]
            if k in self.shed:
                continue
            r = self.restored_at.get(k)
            if r is not None and now - r < e["min_on_s"]:
                continue
            return k
        return None

    def _clear_run_ok(self, inp: Inputs, now: float, va: float | None) -> bool:
        """Restore only inside a fresh, continuous < CLEAR_W run of >= CLEAR_HOLD_S (W)."""
        tr = self.trig
        if not self._power_fresh_since(inp, now) or tr.raised:
            return False
        if tr.low_start is None or tr.last_t is None:
            return False
        if tr.last_t - tr.low_start < cfg.CLEAR_HOLD_S:
            return False
        if va is not None and va >= cfg.CLEAR_W:
            return False
        return True

    def status(self) -> dict:
        return {
            "gate": self.gate,
            "raised": bool(self.by is not None),
            "by": self.by,
            "value": round(float(self.value), 1) if self.value is not None else None,
            "would_shed": list(self.shed),
            "sheds_last_hour": len(self.shed_times),
        }
