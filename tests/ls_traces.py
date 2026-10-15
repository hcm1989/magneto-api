"""v0.98a: real-shaped power_w traces (seeded, deterministic; ~2 s Mystique cadence).

Synthetic on purpose: real Pi traces are off-limits (never the Pi) and would leak
household data. Shapes follow the observed profile: 250-700 W base with a fridge
compressor duty cycle, kettle/oven/heater blocks, and +-15 W meter jitter.
Each trace is a list of (t_offset_s, w) with t starting at 0.
"""
from __future__ import annotations

import random


def blocks(spec: list[tuple[float, float]], *, step: float = 2.0, jitter: float = 0.0,
           seed: int = 1, t0: float = 0.0) -> list[tuple[float, float]]:
    """spec = [(duration_s, watts), ...] -> samples every `step` s (watts None = gap)."""
    rnd = random.Random(seed)
    out: list[tuple[float, float]] = []
    t = t0
    for dur, w in spec:
        end = t + dur
        while t < end - 1e-9:
            if w is not None:
                out.append((round(t, 3), round(w + (rnd.uniform(-jitter, jitter) if jitter else 0.0), 1)))
            t += step
    return out


def household_day(seed: int = 7, hours: float = 24.0, *, peaks: bool = False) -> list[tuple[float, float]]:
    """A day: base + fridge + kettle/oven; peaks=True adds two >3105 W episodes (oven+kettle)."""
    rnd = random.Random(seed)
    out: list[tuple[float, float]] = []
    n = int(hours * 3600 / 2)
    kettle_until = -1.0
    oven_until = -1.0
    for i in range(n):
        t = i * 2.0
        hour = (t / 3600.0) % 24
        base = 280 + (250 if 7 <= hour < 23 else 0)
        fridge = 110 if (t % 2400) < 900 else 0
        if t > kettle_until and (peaks or t > oven_until) and rnd.random() < 0.0008:
            kettle_until = t + rnd.uniform(90, 180)
        if t > oven_until and (peaks or t > kettle_until) and 12 <= hour < 13.5 and rnd.random() < 0.002:
            oven_until = t + rnd.uniform(600, 1200)
        w = base + fridge
        if t <= kettle_until:
            w += 1850
        if t <= oven_until:
            w += 1100 if not peaks else 1600
        if peaks and (t <= kettle_until) and (t <= oven_until):
            w += 200
        out.append((t, round(w + rnd.uniform(-15, 15), 1)))
    return out
