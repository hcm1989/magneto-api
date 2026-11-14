"""v1.70 offline bill-window pack. Dummy P1 fixtures only. No network, no token, no env."""
from __future__ import annotations

import itertools
import json
import subprocess
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from zoneinfo import ZoneInfo

from tools import bill_window_pack as pack

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "bill_window"
Z = ZoneInfo("Europe/Lisbon")
START = date(2026, 10, 11)
END = date(2026, 11, 10)
BILLED = Decimal("347")
BILLED_EUR = Decimal("65.60")
TOL = Decimal("6.94")

U1 = pack.U1_REASON
T0_BLOCK = pack.T0_BLOCK_REASON
Q2_WITHIN = pack.Q2_WITHIN_REASON


def _run(raw: bytes, q1="yes", q2="yes", billed_kwh=BILLED, billed_eur=BILLED_EUR):
    return pack.report_from_p1(
        raw,
        start=START,
        end=END,
        billed_kwh=billed_kwh,
        billed_eur=billed_eur,
        q1=q1,
        q2=q2,
    )


def _load(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _r2(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _money(value) -> Decimal:
    return Decimal(str(value))


def test_hours_from_utc_epochs_not_same_zone_subtraction():
    """745 h for both windows. Same-zone subtraction is 744 and must not be used."""
    pairs = (
        (date(2026, 10, 11), date(2026, 11, 11)),
        (date(2026, 10, 10), date(2026, 11, 10)),
    )
    for start, end_exclusive in pairs:
        a = datetime(start.year, start.month, start.day, tzinfo=Z)
        b = datetime(end_exclusive.year, end_exclusive.month, end_exclusive.day, tzinfo=Z)
        same_zone_h = (b - a).total_seconds() / 3600
        assert same_zone_h == 744
        assert pack.window_hours(start, end_exclusive) == 745
        assert (b.timestamp() - a.timestamp()) / 3600 == 745


def test_window_utc_strings_and_745_hours():
    report = _run(_load("dst_window.txt"))
    assert report["window_T1"] == {
        "start_utc": "2026-10-10T23:00:00Z",
        "end_utc": "2026-11-11T00:00:00Z",
        "hours": 745,
        "days": 31,
    }
    assert report["window_T0"] == {
        "start_utc": "2026-10-09T23:00:00Z",
        "end_utc": "2026-11-10T00:00:00Z",
        "hours": 745,
        "days": 31,
        "role": "diagnostic",
    }
    assert report["schema_version"] == 1
    text = _load("dst_window.txt").decode()
    assert "2026-10-25 " in text
    assert "2026-10-09 " in text
    assert "2026-11-12 " in text
    assert len(text.splitlines()) == 35


def test_tolerance_max_of_two_percent_and_five():
    assert pack.tolerance_kwh(Decimal("347")) == Decimal("6.94")
    assert pack.tolerance_kwh(Decimal("200")) == Decimal("5")
    assert pack.tolerance_kwh(Decimal("250")) == Decimal("5")
    assert pack.tolerance_kwh(Decimal("251")) == Decimal("5.02")
    inside = _run(_exact_wh(347_000 + 6_940), billed_kwh=Decimal("347"))
    outside = _run(_exact_wh(347_000 + 6_941), billed_kwh=Decimal("347"))
    assert inside["tolerance_kwh"] == 6.94
    assert inside["verdict"] == "PASS"
    assert outside["verdict"] == "FAIL"
    low = _run(_exact_wh(200_000), billed_kwh=Decimal("200"))
    assert low["tolerance_kwh"] == 5
    assert low["verdict"] == "PASS"
    low_out = _run(_exact_wh(206_000), billed_kwh=Decimal("200"))
    assert low_out["verdict"] == "FAIL"
    low_in = _run(_exact_wh(204_000), billed_kwh=Decimal("200"))
    assert low_in["verdict"] == "PASS"


def test_cost_rounds_each_line_then_sums_to_65_60():
    energy = Decimal("347") * Decimal("0.1671") * Decimal("0.98")
    power = Decimal(31) * Decimal("0.2833")
    assert _r2(energy) + _r2(power) == Decimal("65.60")
    assert _r2(energy + power) == Decimal("65.61")
    assert pack.cost_eur(Decimal("347"), 31) == Decimal("65.60")
    route = _r2(Decimal("347") * Decimal("0.1638")) + _r2(power)
    assert route == Decimal("65.62")
    assert pack.route_eur(Decimal("347"), 31) == route
    report = _run(_load("flat_3days.txt"))
    assert report["kwh_T1"] == 347
    assert _money(report["cost"]["our_eur"]) == Decimal("65.60")
    assert _money(report["cost"]["our_eur"]) != Decimal("65.61")
    assert report["cost"]["rule"] == pack.COST_RULE
    assert _money(report["cost"]["billed_eur"]) == Decimal("65.60")
    assert _money(report["cost"]["delta_eur"]) == Decimal("0")
    assert _money(report["route_compat"]["eur_for"]) == Decimal("65.62")
    assert report["route_compat"]["tolerance_kwh"] == 2
    assert _money(report["context"]["one_end_shift_1_day_kwh"]) == Decimal("11.19")


def test_split_is_unavailable_never_invented_numbers():
    report = _run(_load("dst_window.txt"))
    assert report["split"] == {
        "status": "unavailable",
        "reason": "no sub-day history for window",
    }
    assert set(report["split"]) == {"status", "reason"}
    assert report["edp_split_kwh"] == {"vazio": 165, "ponta": 23, "cheias": 159}


def test_dst_window_passes_with_q_flags():
    report = _run(_load("dst_window.txt"))
    assert report["verdict"] == "PASS"
    assert report["reasons"] == ["T-1 within tolerance"]
    assert report["day_flags"] == []
    assert report["confirmations"] == {"q1_export_none": True, "q2_whole_house": True}
    assert report["boundary"]["T1_start"]["source"] == "snap"
    assert report["boundary"]["T1_end"]["source"] == "snap"
    assert report["boundary"]["T1_start"]["late"] is False
    assert report["boundary"]["T1_end"]["late"] is False
    ends = {(row["from"], row["to"]) for row in report["reported_only"]}
    assert ("2026-10-09", "2026-10-10") in ends
    assert ("2026-11-11", "2026-11-12") in ends
    _assert_bound(report)


def test_defaults_never_pass_or_fail():
    report = _run(_load("dst_window.txt"), q1=None, q2=None)
    assert report["verdict"] == "INCONCLUSIVE"
    assert report["verdict"] not in ("PASS", "FAIL")
    assert report["confirmations"] == {"q1_export_none": None, "q2_whole_house": None}
    assert Q2_WITHIN in report["reasons"]
    assert "export unconfirmed (Q1)" in report["reasons"]
    assert T0_BLOCK not in report["reasons"]


def test_q1_no_within_tolerance_is_inconclusive():
    report = _run(_load("dst_window.txt"), q1="no", q2="yes")
    assert report["verdict"] == "INCONCLUSIVE"
    assert "export present (--q1 no)" in report["reasons"]
    assert report["confirmations"]["q1_export_none"] is False
    assert report["confirmations"]["q2_whole_house"] is True


def test_q2_unconfirmed_exact_reason_when_numbers_agree():
    report = _run(_load("dst_window.txt"), q1="yes", q2=None)
    assert report["verdict"] == "INCONCLUSIVE"
    assert Q2_WITHIN in report["reasons"]


def test_fixture_nearest_pm1_and_pm2_inconclusive_pm3_unknown():
    pm1 = _run(_load("nearest_pm1.txt"))
    assert pm1["verdict"] == "INCONCLUSIVE"
    end = pm1["boundary"]["T1_end"]
    assert end["source"] == "nearest"
    assert abs((date.fromisoformat(end["date"]) - date(2026, 11, 11)).days) == 1
    assert "boundary late or nearest" in pm1["reasons"]
    _assert_bound(pm1)

    pm2 = _run(_load("nearest_pm2.txt"))
    assert pm2["verdict"] == "INCONCLUSIVE"
    end2 = pm2["boundary"]["T1_end"]
    assert end2["source"] == "nearest"
    assert abs((date.fromisoformat(end2["date"]) - date(2026, 11, 11)).days) == 2
    assert pm2["kwh_T0"] is None
    assert pm2["band_kwh"] is None
    assert T0_BLOCK in pm2["reasons"]

    pm3 = _run(_load("nearest_pm3.txt"))
    assert pm3["verdict"] == "UNKNOWN"
    assert pm3["boundary"]["T1_end"] is None
    assert pm3["kwh_T1"] is None
    assert any("2026-11-11" in reason and "±2" in reason for reason in pm3["reasons"])


def test_fixture_late_boundary_inconclusive():
    report = _run(_load("late_boundary.txt"))
    assert report["verdict"] == "INCONCLUSIVE"
    assert report["boundary"]["T1_end"]["late"] is True
    assert report["boundary"]["T1_end"]["source"] == "snap"
    assert abs(_money(report["delta_kwh_T1"])) <= TOL
    assert report["reasons"] == ["boundary late or nearest"]


def test_fixture_decrease_unknown():
    report = _run(_load("decrease.txt"))
    assert report["verdict"] == "UNKNOWN"
    assert report["reasons"] == ["counter decrease between 2026-10-15 and 2026-10-16"]
    assert report["day_flags"] == []
    assert abs(_money(report["delta_kwh_T1"])) <= TOL


def test_fixture_flat_three_days_inconclusive():
    report = _run(_load("flat_3days.txt"))
    assert report["verdict"] == "INCONCLUSIVE"
    flats = [row for row in report["day_flags"] if row["flag"] == "flat"]
    assert [row["day"] for row in flats] == ["2026-10-12", "2026-10-13", "2026-10-14"]
    assert all(row["kwh"] < 1 for row in flats)
    assert report["reasons"] == ["flat days"]
    assert abs(_money(report["delta_kwh_T1"])) <= TOL


def test_fixture_coarse_step_passes_inside_the_bound():
    report = _run(_load("coarse_boundary.txt"))
    assert report["verdict"] == "PASS"
    coarse = int(report["boundary"]["T1_start"]["wh"] % 1000 == 0) + int(
        report["boundary"]["T1_end"]["wh"] % 1000 == 0
    )
    assert coarse >= 1
    assert report["bound_kwh"]["worst"] >= 1
    assert abs(_money(report["delta_kwh_T1"])) <= _money(report["bound_kwh"]["worst"])
    _assert_bound(report)


def test_fixture_future_t_is_s4_unknown():
    report = _run(_load("s4_future.txt"))
    assert report["verdict"] == "UNKNOWN"
    assert any("2026-10-20" in reason and "S-4" in reason for reason in report["reasons"])
    assert abs(_money(report["delta_kwh_T1"])) <= TOL


def test_fixture_spike_day_inconclusive():
    report = _run(_load("spike_day.txt"))
    assert report["verdict"] == "INCONCLUSIVE"
    assert report["day_flags"] == [{"day": "2026-10-20", "kwh": 121, "flag": "spike"}]
    assert report["reasons"] == ["spike days"]
    assert abs(_money(report["delta_kwh_T1"])) <= TOL


def test_flat_and_spike_thresholds():
    flat = _varied({date(2026, 10, 20): 999})
    exact = _varied({date(2026, 10, 20): 1000})
    at_cap = _varied({date(2026, 10, 20): 120_000})
    over = _varied({date(2026, 10, 20): 120_001})
    assert [row["flag"] for row in _run(flat)["day_flags"]] == ["flat"]
    assert _run(exact)["day_flags"] == []
    assert _run(at_cap)["day_flags"] == []
    assert [row["flag"] for row in _run(over)["day_flags"]] == ["spike"]


def test_carry_s4_ten_minutes_ok_twenty_minutes_unknown():
    ok = _run(_with_t(date(2026, 11, 11), "2026-11-10T23:50:00+00:00"))
    edge = _run(_with_t(date(2026, 11, 11), "2026-11-10T23:45:00+00:00"))
    early = _run(_with_t(date(2026, 11, 11), "2026-11-10T23:40:00+00:00"))
    assert ok["verdict"] == "PASS"
    assert edge["verdict"] == "PASS"
    assert ok["boundary"]["T1_end"]["late"] is False
    assert early["verdict"] == "UNKNOWN"
    assert any("S-4" in reason for reason in early["reasons"])
    # October carry expressed as WEST and as UTC is the same instant.
    west = _run(_with_t(date(2026, 10, 11), "2026-10-10T23:50:00+01:00"))
    utc = _run(_with_t(date(2026, 10, 11), "2026-10-10T22:50:00+00:00"))
    assert west["verdict"] == "PASS"
    assert utc["verdict"] == "PASS"


def test_s4_range_matches_paper_cases():
    cases = (
        ("2026-10-11", "2026-10-10T23:50:00+01:00", False),
        ("2026-10-11", "2026-10-10T23:40:00+01:00", True),
        ("2026-10-11", "2026-10-10T23:45:00+01:00", False),
        ("2026-10-11", "2026-10-11T00:00:05+01:00", False),
        ("2026-10-11", "2026-10-11T14:00:00+01:00", False),
        ("2026-10-11", "2026-10-12T00:00:00+01:00", True),
        ("2026-10-25", "2026-10-24T23:50:00+01:00", False),
        ("2026-10-25", "2026-10-25T23:59:00+00:00", False),
        ("2026-10-26", "2026-10-25T23:50:00+00:00", False),
        ("2026-10-26", "2026-10-25T23:40:00+00:00", True),
        ("2026-11-11", "2026-11-10T23:50:00Z", False),
        ("2026-11-11", "2026-11-01T10:00:00+00:00", True),
        ("2026-10-11", "2026-10-10T22:50:00+00:00", False),
    )
    for key, t_iso, outside in cases:
        y, m, d = (int(part) for part in key.split("-"))
        got = pack.s4_outside(date(y, m, d), datetime.fromisoformat(t_iso.replace("Z", "+00:00")))
        assert got is outside, (key, t_iso, got, outside)
    assert pack.CARRY_OVER_S == 900


def test_crlf_utf8_bom_and_trailing_space_match_lf():
    lf = _load("dst_window.txt")
    crlf = lf.replace(b"\n", b"\r\n")
    bom = b"\xef\xbb\xbf" + crlf
    spaced = b"\n".join(line + b"  " for line in lf.splitlines()) + b"\n\n\n"
    base = pack.parse_p1(lf)
    assert pack.parse_p1(crlf) == base
    assert pack.parse_p1(bom) == base
    assert [(s.date, s.wh, s.late) for s in pack.parse_p1(spaced)] == [
        (s.date, s.wh, s.late) for s in base
    ]
    assert _run(crlf)["verdict"] == _run(lf)["verdict"] == "PASS"
    assert _run(crlf)["kwh_T1"] == _run(lf)["kwh_T1"]


def test_utf16_bom_asks_for_utf8():
    text = _load("dst_window.txt").decode()
    for bom, encoding in ((b"\xff\xfe", "utf-16-le"), (b"\xfe\xff", "utf-16-be")):
        raw = bom + text.encode(encoding)
        report = _run(raw)
        assert report["verdict"] == "UNKNOWN"
        assert report["reasons"] == [pack.UTF16_REASON]


def test_malformed_line_and_duplicate_date_name_the_line():
    good = _load("dst_window.txt").decode().splitlines()
    bad = "\n".join([good[0], "", "not a snapshot", good[1]]) + "\n"
    report = _run(bad.encode())
    assert report["verdict"] == "UNKNOWN"
    assert any("line 3" in reason for reason in report["reasons"])

    dup = "\n".join([good[0], good[1], good[0]]) + "\n"
    report = _run(dup.encode())
    assert report["verdict"] == "UNKNOWN"
    assert any("line 3" in reason and "2026-10-09" in reason for reason in report["reasons"])

    null_wh = b"2026-10-12 null 2026-10-12T00:00:01+01:00 late=false\n"
    late_null = b"2026-10-12 1 2026-10-12T00:00:01+01:00 late=null\n"
    assert _run(null_wh)["verdict"] == "UNKNOWN"
    assert "line 1" in _run(null_wh)["reasons"][0]
    assert "line 1" in _run(late_null)["reasons"][0]


def test_gap_is_not_flagged_flat_or_spike():
    report = _run(_gap_flat_per_day())
    assert report["verdict"] == "PASS"
    assert report["day_flags"] == []
    assert report["gaps"]
    assert any(row["per_day_kwh"] < 1 and row["days"] > 1 for row in report["gaps"])

    spiked = _run(_gap_spike_both_windows_high())
    assert spiked["verdict"] == "FAIL"
    assert spiked["day_flags"] == []
    assert any(row["per_day_kwh"] > 120 and row["days"] > 1 for row in spiked["gaps"])
    assert spiked["reasons"] == ["T-1 and T-0 both outside tolerance on the same side"]


def test_edge_decrease_is_reported_only():
    report = _run(_edge_decrease())
    assert report["verdict"] == "PASS"
    assert report["day_flags"] == []
    assert any(row["decrease"] and row["from"] == "2026-10-09" for row in report["reported_only"])
    assert not any("counter decrease" in reason for reason in report["reasons"])


def test_edge_s4_does_not_unknown():
    """A bad t on 9 Oct is reported, and it is not a STOP unless that snap is a T-1 boundary."""
    raw = _with_t(date(2026, 10, 9), "2026-12-01T00:00:00Z", base=_load("dst_window.txt"))
    report = _run(raw)
    assert report["verdict"] == "PASS"
    assert not any("S-4" in reason for reason in report["reasons"])
    assert {"date": "2026-10-09", "s4": True} in report["reported_only"]


def test_nearest_t1_boundary_outside_scope_is_unknown():
    """A 12 Nov snap picked as the T-1 end is still under the decrease rule and S-4.

    Without that, both cases are only INCONCLUSIVE (nearest already blocks PASS/FAIL).
    """
    decreased = _nearest_nov12(wh_nov12=6_300_000, t_nov12="2026-11-11T23:50:00+00:00")
    report = _run(decreased)
    assert report["boundary"]["T1_end"]["date"] == "2026-11-12"
    assert report["boundary"]["T1_end"]["source"] == "nearest"
    assert report["verdict"] == "UNKNOWN"
    assert any("counter decrease" in reason and "2026-11-12" in reason for reason in report["reasons"])

    off_range = _nearest_nov12(wh_nov12=6_360_000, t_nov12="2026-11-11T23:40:00+00:00")
    report = _run(off_range)
    assert report["boundary"]["T1_end"]["source"] == "nearest"
    assert report["verdict"] == "UNKNOWN"
    assert any("2026-11-12" in reason and "S-4" in reason for reason in report["reasons"])


def test_fixture_nearest_within_tolerance_is_inconclusive():
    report = _run(_load("nearest_within_tol.txt"))
    assert report["verdict"] == "INCONCLUSIVE"
    assert report["boundary"]["T1_end"]["source"] == "nearest"
    assert report["boundary"]["T1_end"]["date"] == "2026-11-12"
    assert report["boundary"]["T1_end"]["t"] == "2026-11-11T23:50:00+00:00"
    assert abs(_money(report["delta_kwh_T1"])) <= TOL
    assert "boundary late or nearest" in report["reasons"]
    assert report["verdict"] != "PASS"


def test_nearest_tie_breaks_to_the_earlier_date():
    earlier = _run(_tie_pair(later_closer=False))
    assert earlier["boundary"]["T1_end"]["date"] == "2026-11-10"
    assert earlier["boundary"]["T1_end"]["source"] == "nearest"
    later = _run(_tie_pair(later_closer=True))
    assert later["boundary"]["T1_end"]["date"] == "2026-11-12"
    assert later["boundary"]["T1_end"]["source"] == "nearest"


def test_t1_out_t0_in_is_inconclusive_not_fail():
    report = _run(_two_windows(360_000, 347_000))
    assert report["verdict"] == "INCONCLUSIVE"
    assert U1 in report["reasons"]
    assert report["verdict"] != "FAIL"


def test_opposite_sides_are_not_fail():
    report = _run(_two_windows(360_000, 330_000))
    assert report["verdict"] == "INCONCLUSIVE"
    assert "T-1 and T-0 outside tolerance on opposite sides" in report["reasons"]


def test_t0_late_blocks_fail_only():
    late_out = _run(_two_windows(360_000, 360_000, t0_end_late=True))
    assert late_out["verdict"] == "INCONCLUSIVE"
    assert T0_BLOCK in late_out["reasons"]
    # T-0 is outside tol and late; T-1 is inside. The late T-0 must not block PASS.
    late_in = _run(_two_windows(347_000, 357_000, t0_end_late=True))
    assert late_in["verdict"] == "PASS"
    assert T0_BLOCK not in late_in["reasons"]
    missing = _run(_exact_wh(347_000, include_t0=False))
    assert missing["kwh_T0"] is None
    assert missing["verdict"] == "PASS"
    assert T0_BLOCK not in missing["reasons"]


def test_fifteen_minute_carry_uses_five_kw_not_env(monkeypatch):
    monkeypatch.setenv("MAGNETO_ENERGY_MAX_KW", "1")
    monkeypatch.setenv("MAGNETO_API_TOKEN", "ci-dummy-token-not-a-secret")
    report = _run(_with_t(date(2026, 11, 11), "2026-11-10T23:45:00+00:00",
                          also=(date(2026, 10, 11), "2026-10-10T23:45:00+01:00")))
    assert report["verdict"] == "PASS"
    assert report["boundary"]["T1_start"]["offset_s"] == 900
    assert report["boundary"]["T1_end"]["offset_s"] == 900
    assert report["bound_kwh"]["worst"] == 2.5


def test_pack_source_is_offline_stdlib():
    src = Path(pack.__file__).read_text(encoding="utf-8")
    for banned in (
        "os.environ",
        "urllib",
        "requests",
        "socket",
        "192.168.68",
        "MAGNETO_API_TOKEN",
        "dotenv",
        "state.json",
    ):
        assert banned not in src
    assert "import os" not in src


def test_cli_q_flags_and_json():
    path = FIXTURES / "dst_window.txt"
    cmd = [
        sys.executable,
        str(ROOT / "tools" / "bill_window_pack.py"),
        "--p1",
        str(path),
        "--start",
        "2026-10-11",
        "--end",
        "2026-11-10",
        "--billed-kwh",
        "347",
        "--billed-eur",
        "65.60",
    ]
    with_flags = subprocess.run(cmd + ["--q1", "yes", "--q2", "yes"], check=True, capture_output=True, text=True)
    with_flags.stdout.encode("ascii")
    assert "\\u00d7" in with_flags.stdout
    body = json.loads(with_flags.stdout)
    assert body["verdict"] == "PASS"
    assert body["cost"]["rule"] == pack.COST_RULE
    plain = subprocess.run(cmd, check=True, capture_output=True, text=True)
    plain_body = json.loads(plain.stdout)
    assert plain_body["verdict"] == "INCONCLUSIVE"
    assert plain_body["verdict"] not in ("PASS", "FAIL")


def test_verdict_truth_table_matches_paper_rules():
    """Paper grid, plus late+nearest and the UNKNOWN axis (3456 cases)."""
    delta = {
        "in": Decimal("0"),
        "out+": Decimal("10"),
        "out-": Decimal("-10"),
        "null": None,
    }
    keys = ("unk", "d1", "d0", "q1", "q2", "b1", "late0", "flag")
    values = (
        (False, True),
        ("in", "out+", "out-"),
        ("in", "out+", "out-", "null"),
        (None, "yes", "no"),
        (None, "yes", "no"),
        ("snap", "late", "nearest", "late+nearest"),
        (False, True),
        (False, True),
    )
    counts = {"UNKNOWN": 0, "INCONCLUSIVE": 0, "PASS": 0, "FAIL": 0}
    double = 0
    noreason = 0
    default_pf = 0
    t0_pass = 0
    for combo in itertools.product(*values):
        case = dict(zip(keys, combo))
        d1 = delta[case["d1"]]
        d0 = delta[case["d0"]]
        verdict, reasons = pack.decide_verdict(
            unknown=case["unk"],
            unknown_reasons=None,
            delta_t1=d1,
            delta_t0=d0,
            tolerance=TOL,
            q1=case["q1"],
            q2=case["q2"],
            t1_start=case["b1"],
            t1_end=case["b1"],
            t0_late=case["late0"],
            has_flat=case["flag"],
            has_spike=False,
        )
        expected = _paper_verdict(case, d1, d0)
        assert verdict == expected
        assert verdict in counts
        counts[verdict] += 1
        clean = (
            case["q1"] == "yes"
            and case["q2"] == "yes"
            and case["b1"] == "snap"
            and not case["flag"]
        )
        fail = (
            clean
            and abs(d1) > TOL
            and d0 is not None
            and not case["late0"]
            and abs(d0) > TOL
            and (d1 > 0) == (d0 > 0)
        )
        pas = clean and abs(d1) <= TOL
        if fail and pas:
            double += 1
        if verdict == "INCONCLUSIVE" and not reasons:
            noreason += 1
        if case["q1"] is None and case["q2"] is None and verdict in ("PASS", "FAIL"):
            default_pf += 1
        if verdict == "PASS" and (case["d0"] == "null" or case["late0"]):
            t0_pass += 1
        if not case["unk"]:
            assert reasons == _paper_reasons(case, d1, d0, verdict)
            out1 = abs(d1) > TOL
            block = out1 and (d0 is None or case["late0"])
            assert (T0_BLOCK in reasons) is (block and verdict == "INCONCLUSIVE")
    assert counts == {"UNKNOWN": 1728, "INCONCLUSIVE": 1718, "PASS": 8, "FAIL": 2}
    assert double == 0
    assert noreason == 0
    assert default_pf == 0
    assert t0_pass == 5
    assert sum(counts.values()) == 3456
    _assert_mixed_boundary_and_spike_grid(delta)


def _assert_mixed_boundary_and_spike_grid(delta: dict) -> None:
    """Spike on/off and independent T-1 start/end classes. 27,648 cases."""
    classes = ("snap", "late", "nearest", "late+nearest")
    seen = 0
    noreason = 0
    default_pf = 0
    block_inside = 0
    for unk, d1_name, d0_name, q1, q2, start, end, late0, flat, spike in itertools.product(
        (False, True),
        ("in", "out+", "out-"),
        ("in", "out+", "out-", "null"),
        (None, "yes", "no"),
        (None, "yes", "no"),
        classes,
        classes,
        (False, True),
        (False, True),
        (False, True),
    ):
        seen += 1
        d1 = delta[d1_name]
        d0 = delta[d0_name]
        verdict, reasons = pack.decide_verdict(
            unknown=unk,
            unknown_reasons=None,
            delta_t1=d1,
            delta_t0=d0,
            tolerance=TOL,
            q1=q1,
            q2=q2,
            t1_start=start,
            t1_end=end,
            t0_late=late0,
            has_flat=flat,
            has_spike=spike,
        )
        expected, expected_reasons = _oracle(
            unk, d1, d0, q1, q2, start, end, late0, flat, spike
        )
        assert verdict == expected
        assert reasons == expected_reasons
        if verdict == "INCONCLUSIVE" and not reasons:
            noreason += 1
        if q1 is None and q2 is None and verdict in ("PASS", "FAIL"):
            default_pf += 1
        if T0_BLOCK in reasons and abs(d1) <= TOL:
            block_inside += 1
    assert seen == 27648
    assert noreason == 0
    assert default_pf == 0
    assert block_inside == 0


def _oracle(unk, d1, d0, q1, q2, start, end, late0, flat, spike):
    if unk:
        return "UNKNOWN", ["missing data or counter decrease"]
    clean = (
        q1 == "yes"
        and q2 == "yes"
        and start == "snap"
        and end == "snap"
        and not flat
        and not spike
    )
    out1 = abs(d1) > TOL
    out0 = d0 is not None and abs(d0) > TOL
    same = d0 is not None and (d1 > 0) == (d0 > 0)
    t0_ok = d0 is not None and not late0
    if clean and out1 and t0_ok and out0 and same:
        return "FAIL", ["T-1 and T-0 both outside tolerance on the same side"]
    if clean and not out1:
        return "PASS", ["T-1 within tolerance"]
    reasons = []
    if out1 and d0 is not None and abs(d0) <= TOL:
        reasons.append(U1)
    if q2 is None:
        reasons.append(Q2_WITHIN if not out1 else "supply point unconfirmed (Q2)")
    if q1 is None:
        reasons.append("export unconfirmed (Q1)")
    if start != "snap" or end != "snap":
        reasons.append("boundary late or nearest")
    if flat:
        reasons.append("flat days")
    if spike:
        reasons.append("spike days")
    if q1 == "no":
        reasons.append("export present (--q1 no)")
    if q2 == "no":
        reasons.append("supply point not whole house (--q2 no)")
    if out1 and (d0 is None or late0):
        reasons.append(T0_BLOCK)
    if out1 and out0 and not same:
        reasons.append("T-1 and T-0 outside tolerance on opposite sides")
    return "INCONCLUSIVE", reasons


def _paper_verdict(case, d1, d0) -> str:
    if case["unk"]:
        return "UNKNOWN"
    clean = (
        case["q1"] == "yes"
        and case["q2"] == "yes"
        and case["b1"] == "snap"
        and not case["flag"]
    )
    t0_ok = d0 is not None and not case["late0"]
    fail = (
        clean
        and abs(d1) > TOL
        and t0_ok
        and abs(d0) > TOL
        and (d1 > 0) == (d0 > 0)
    )
    if fail:
        return "FAIL"
    if clean and abs(d1) <= TOL:
        return "PASS"
    return "INCONCLUSIVE"


def _paper_reasons(case, d1, d0, verdict) -> list[str]:
    if verdict == "UNKNOWN":
        return ["missing data or counter decrease"]
    if verdict == "FAIL":
        return ["T-1 and T-0 both outside tolerance on the same side"]
    if verdict == "PASS":
        return ["T-1 within tolerance"]
    out1 = abs(d1) > TOL
    reasons = []
    if out1 and d0 is not None and abs(d0) <= TOL:
        reasons.append(U1)
    if case["q2"] is None:
        reasons.append(Q2_WITHIN if not out1 else "supply point unconfirmed (Q2)")
    if case["q1"] is None:
        reasons.append("export unconfirmed (Q1)")
    if case["b1"] != "snap":
        reasons.append("boundary late or nearest")
    if case["flag"]:
        reasons.append("flat days")
    if case["q1"] == "no":
        reasons.append("export present (--q1 no)")
    if case["q2"] == "no":
        reasons.append("supply point not whole house (--q2 no)")
    if out1 and (d0 is None or case["late0"]):
        reasons.append(T0_BLOCK)
    if out1 and d0 is not None and abs(d0) > TOL and (d1 > 0) != (d0 > 0):
        reasons.append("T-1 and T-0 outside tolerance on opposite sides")
    return reasons


def _assert_bound(report) -> None:
    boundary = report["boundary"]
    offset_s = 0
    coarse = 0
    gap_days = 0
    targets = {"T1_start": date(2026, 10, 11), "T1_end": date(2026, 11, 11)}
    for key, target in targets.items():
        row = boundary[key]
        offset_s += row["offset_s"]
        if row["wh"] % 1000 == 0:
            coarse += 1
        if row["source"] == "nearest":
            gap_days += abs((date.fromisoformat(row["date"]) - target).days)
    kwh = Decimal(str(report["kwh_T1"]))
    hours = Decimal(report["window_T1"]["hours"])
    offset_h = Decimal(offset_s) / Decimal(3600)
    extra = Decimal(gap_days) * BILLED / Decimal(31)
    typical = offset_h * (kwh / hours) + extra
    worst = offset_h * Decimal(5) + Decimal(coarse) + extra
    assert report["bound_kwh"]["typical"] == pack.emit_kwh(typical)
    assert report["bound_kwh"]["worst"] == pack.emit_kwh(worst)


def _line(d: date, wh: int, t: str | None = None, late: bool = False) -> str:
    if t is None:
        t = datetime(d.year, d.month, d.day, second=4, tzinfo=Z).isoformat()
    return f"{d.isoformat()} {wh} {t} late={'true' if late else 'false'}"


def _dates():
    d = date(2026, 10, 9)
    last = date(2026, 11, 12)
    while d <= last:
        yield d
        d += timedelta(days=1)


def _exact_wh(t1_delta: int, *, include_t0: bool = True, t0_delta: int | None = None) -> bytes:
    """Four boundary snaps, plus edges, with an exact T-1 Wh delta (and matching T-0)."""
    t0_delta = t1_delta if t0_delta is None else t0_delta
    start_wh = 6_000_000
    rows = {
        date(2026, 10, 9): start_wh - 11_200,
        date(2026, 10, 10): start_wh,
        date(2026, 10, 11): start_wh + 11_200,
        date(2026, 11, 10): start_wh + t0_delta,
        date(2026, 11, 11): start_wh + 11_200 + t1_delta,
        date(2026, 11, 12): start_wh + 11_200 + t1_delta + 11_200,
    }
    if not include_t0:
        del rows[date(2026, 10, 10)]
        del rows[date(2026, 11, 10)]
    return _render(rows)


def _two_windows(t1_delta: int, t0_delta: int, *, t0_end_late: bool = False) -> bytes:
    start_wh = 6_000_000
    rows = {
        date(2026, 10, 10): (start_wh, False),
        date(2026, 10, 11): (start_wh + 11_000, False),
        date(2026, 11, 10): (start_wh + t0_delta, t0_end_late),
        date(2026, 11, 11): (start_wh + 11_000 + t1_delta, False),
    }
    lines = []
    for d in sorted(rows):
        wh, late = rows[d]
        t = None
        if late:
            t = datetime(d.year, d.month, d.day, 14, tzinfo=Z).isoformat()
        lines.append(_line(d, wh, t, late))
    return ("\n".join(lines) + "\n").encode()


def _render(rows: dict[date, int], t_of=None, late_on=None) -> bytes:
    t_of = t_of or {}
    late_on = late_on or set()
    lines = [_line(d, rows[d], t_of.get(d), d in late_on) for d in sorted(rows)]
    return ("\n".join(lines) + "\n").encode()


def _base_rows() -> dict[date, int]:
    rows = {}
    wh = 6_000_000
    for d in _dates():
        rows[d] = wh
        wh += 11_200
    return rows


def _with_t(day: date, t: str, *, base: bytes | None = None, also=None) -> bytes:
    if base is None:
        text = _render(_base_rows()).decode()
    else:
        text = base.decode()
    wanted = {day: t}
    if also is not None:
        wanted[also[0]] = also[1]
    lines = []
    for line in text.splitlines():
        d = date.fromisoformat(line.split()[0])
        if d in wanted:
            parts = line.split()
            parts[2] = wanted[d]
            line = " ".join(parts)
        lines.append(line)
    return ("\n".join(lines) + "\n").encode()


def _varied(overrides: dict[date, int]) -> bytes:
    """Daily 11.2 kWh, with Wh deltas replaced for the given step-start dates."""
    rows = _base_rows()
    for day, delta in overrides.items():
        shift = delta - 11_200
        d = day + timedelta(days=1)
        last = date(2026, 11, 12)
        while d <= last:
            if d in rows:
                rows[d] += shift
            d += timedelta(days=1)
    return _render(rows)


def _gap_flat_per_day() -> bytes:
    rows = _base_rows()
    # 500 Wh across 15→17 Oct (2 days): per-day 0.25 kWh, which must not be flat.
    # The missing 21.9 kWh is put on the next single day so the window total stays inside tol.
    del rows[date(2026, 10, 16)]
    for d in list(rows):
        if d >= date(2026, 10, 17):
            rows[d] -= 21_900
    for d in list(rows):
        if d >= date(2026, 10, 18):
            rows[d] += 21_900
    return _render(rows)


def _gap_spike_both_windows_high() -> bytes:
    present = [d for d in _dates() if d != date(2026, 10, 16)]
    wh = 1_000_000
    rows = {}
    for i, d in enumerate(present):
        rows[d] = wh
        if i + 1 == len(present):
            break
        wh += 255_000 if d == date(2026, 10, 15) else 5_000 * (present[i + 1] - d).days
    return _render(rows)


def _edge_decrease() -> bytes:
    rows = _base_rows()
    # 9 Oct reading sits above 10 Oct. In-window counters still rise.
    rows[date(2026, 10, 9)] = rows[date(2026, 10, 10)] + 50_000
    return _render(rows)


def _nearest_nov12(*, wh_nov12: int, t_nov12: str) -> bytes:
    """11 Nov missing. 12 Nov is nearer to that midnight than 10 Nov."""
    rows = {
        date(2026, 10, 10): 6_000_000,
        date(2026, 10, 11): 6_011_200,
        date(2026, 11, 10): 6_350_000,
        date(2026, 11, 12): wh_nov12,
    }
    return _render(rows, t_of={date(2026, 11, 12): t_nov12})


def _tie_pair(*, later_closer: bool) -> bytes:
    rows = {
        date(2026, 10, 10): 6_000_000,
        date(2026, 10, 11): 6_011_200,
        date(2026, 11, 10): 6_300_000,
        date(2026, 11, 12): 6_320_000,
    }
    if later_closer:
        t_of = {
            date(2026, 11, 10): datetime(2026, 11, 10, 0, 0, 4, tzinfo=Z).isoformat(),
            date(2026, 11, 12): "2026-11-11T23:50:00+00:00",
        }
    else:
        # 23 h 45 min either side of 11 Nov 00:00. Equal |t − boundary|; earlier date wins.
        t_of = {
            date(2026, 11, 10): "2026-11-10T00:15:00+00:00",
            date(2026, 11, 12): "2026-11-11T23:45:00+00:00",
        }
    return _render(rows, t_of=t_of)
