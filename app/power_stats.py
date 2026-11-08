"""v1.61: Mystique power_w window stats (pure; no I/O, no asyncio, no MQTT).

Built only from a copy of the existing power_w ring (live and restored samples).
No new state, no persistence, no topic. ``source`` is
"magneto-api receive of power_w (live and restored)".

Mean is the arithmetic sample mean (not time-weighted). It is the exact rational
mean of the finite inputs, rounded half-even to 0.1 W. The sum is exact
``fractions.Fraction`` arithmetic: ``statistics.mean`` is not used, and the
values are not divided before summing (that overflows, e.g. three copies of
``sys.float_info.max``). Rounding never multiplies the float by ten first
(``M * 10`` overflows); the tenth is taken on the integer numerator.

Even-n median is ``a/2 + b/2`` in that same exact arithmetic, so a pair of
maxima does not overflow the way ``(a + b) / 2`` does in float. Odd-n median
is the middle value. ``p95`` is nearest-rank, index ``ceil(0.95 * n) - 1``.
"""
from __future__ import annotations

from datetime import datetime, timezone, tzinfo
from fractions import Fraction

TOPIC = "qe/asteroid-m/mystique/power_w"
SOURCE = "magneto-api receive of power_w (live and restored)"
SCHEMA_VERSION = 1
HISTORY_WINDOW_S = 3600


def _round_half_even_div(numer: int, denom: int) -> int:
    """Nearest integer to ``numer / denom``, half ties to even. ``denom > 0``."""
    sign = -1 if numer < 0 else 1
    numer = -numer if numer < 0 else numer
    quot, rem = divmod(numer, denom)
    twice = rem * 2
    if twice > denom or (twice == denom and quot % 2 == 1):
        quot += 1
    return sign * quot


def _r1_exact(q: Fraction) -> float:
    """Publish ``q`` at 0.1 W. Finite for every finite accepted watt."""
    tenths = _round_half_even_div(q.numerator * 10, q.denominator)
    return float(Fraction(tenths, 10))


def _r1(value: float) -> float:
    """1 decimal for durations. Built-in ``round`` (not a float scaled by 10)."""
    return round(float(value), 1)


def _r3(value: float) -> float:
    return round(float(value), 3)


def _iso(wall: float, tz: tzinfo | None) -> str:
    return datetime.fromtimestamp(wall, tz or timezone.utc).isoformat(timespec="seconds")


def _p95_index(n: int) -> int:
    """``ceil(0.95 * n) - 1`` with ``0.95 = 19/20`` (exact for every ring length)."""
    return (19 * n + 19) // 20 - 1


def _mean_q(values: list[float]) -> Fraction:
    total = Fraction(0)
    for w in values:
        total += Fraction(w)
    return total / len(values)


def _median_q(ascending: list[float]) -> Fraction:
    n = len(ascending)
    mid = n // 2
    if n % 2 == 1:
        return Fraction(ascending[mid])
    # a/2 + b/2. Exact, so the float (a+b)/2 overflow does not apply.
    return Fraction(ascending[mid - 1]) / 2 + Fraction(ascending[mid]) / 2


def build_power_stats(
    samples: list[tuple[float, float]],
    *,
    as_of_t: float,
    window_s: int = HISTORY_WINDOW_S,
    now_mono: float,
    live_at: float | None,
    link_down_since: float | None,
    power_ttl_s: float,
    tz: tzinfo | None = None,
    ring_persist_capable: bool = False,
    topic: str = TOPIC,
) -> dict[str, object] | None:
    """Stats body, or None when no sample lies in the closed window.

    A sample is in window iff ``as_of_t - window_s <= t <= as_of_t``. Future
    ``t`` is excluded and not counted. Rows are sorted by ``t`` (stable) before
    every statistic. ``last.live`` is the freshness of the power_w topic receive
    (one monotonic age against ``power_ttl_s``), not the origin of ``last``.
    ``restored_samples_included`` is the inclusion rule: restored ring entries
    are not filtered out. The ring does not record origin.
    """
    as_of_t = float(as_of_t)
    window_s = int(window_s)
    lo = as_of_t - window_s
    rows = [(float(t), float(w)) for t, w in samples if lo <= float(t) <= as_of_t]
    if not rows:
        return None
    rows.sort(key=lambda item: item[0])

    min_w, min_t = rows[0][1], rows[0][0]
    max_w, max_t = rows[0][1], rows[0][0]
    for t, w in rows[1:]:
        if w < min_w:
            min_w, min_t = w, t
        if w > max_w:
            max_w, max_t = w, t

    ascending = sorted(w for _, w in rows)
    n = len(rows)
    mean_q = _mean_q(ascending)
    median_q = _median_q(ascending)
    p95_q = Fraction(ascending[_p95_index(n)])

    first_t = rows[0][0]
    last_t, last_w = rows[-1]
    if n < 2:
        largest: float | None = None
    else:
        largest = _r1(max(rows[i + 1][0] - rows[i][0] for i in range(n - 1)))

    if live_at is None:
        live = False
    else:
        age = float(now_mono) - float(live_at)
        live = float(power_ttl_s) <= 0 or age <= float(power_ttl_s)

    if link_down_since is None:
        link = "up"
        down: float | None = None
    else:
        link = "down"
        down = _r1(max(0.0, float(now_mono) - float(link_down_since)))

    return {
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "topic": topic,
        "as_of": _iso(as_of_t, tz),
        "as_of_t": _r3(as_of_t),
        "window_s": window_s,
        "samples": n,
        "coverage": {
            "first_t": _r3(first_t),
            "last_t": _r3(last_t),
            "span_s": _r1(last_t - first_t),
            "largest_gap_s": largest,
        },
        "w": {
            "min": _r1_exact(Fraction(min_w)),
            "min_t": _r3(min_t),
            "max": _r1_exact(Fraction(max_w)),
            "max_t": _r3(max_t),
            "mean": _r1_exact(mean_q),
            "median": _r1_exact(median_q),
            "p95": _r1_exact(p95_q),
        },
        "last": {
            "w": _r1_exact(Fraction(last_w)),
            "t": _r3(last_t),
            "age_s": _r1(max(0.0, as_of_t - last_t)),
            "live": live,
        },
        "api_mqtt": {"link": link, "down_for_s": down},
        "persistence": {
            "ring_persist_capable": bool(ring_persist_capable),
            "restored_samples_included": True,
        },
    }
