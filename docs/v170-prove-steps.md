# v1.70 prove steps — EDP bill-window pack (offline)

Frozen procedure for v1.70 paper r3 `b80ec943`. The sha256 of this file is recorded in the PR body. Helder only. Bots never touch the Pi, never read a token, and never call 192.168.68.109.

No new code runs on the Pi. The pack runs off the Pi on the P1 text. Q1 and Q2 below are Helder's answers, relayed per Benje (00:33 WET 14 Nov 2026).

- Q1: `no solar, no export` → `--q1 yes`
- Q2: `yes, Countis measures the whole house after the main breaker` → `--q2 yes`

Window T-1 (the verdict): `[2026-10-10T23:00:00Z, 2026-11-11T00:00:00Z)`, 745 h, 31 days. T-0 is diagnostic only.

## 7.2 Pi (Helder, bash, read-only unless he OKs P2)

Never echo the token. The Pi side is P0, P1, and the optional P2 only.

- P0. `systemctl is-active magneto-api` → `active`. Note the time.
- P0b. `command -v jq` → a path. **STOP if `jq` is not installed; do not install packages on the Pi as part of this check.**
- P1. Coverage (whitelisted, read-only). Expect 35 lines (9 Oct – 12 Nov). Save the output **verbatim** as `v170-p1.txt` and carry it to the desktop or the box. Note missing dates and any `late=true`. Save it as UTF-8 (for example, paste into Notepad and Save as UTF-8). A PowerShell 5.1 `>` redirect writes UTF-16, which the pack rejects with 're-save v170-p1.txt as UTF-8'.

```bash
sudo jq -r '.energy_snapshots // {} | to_entries[] | select(.key>="2026-10-09" and .key<="2026-11-12") | "\(.key) \(.value.wh) \(.value.t) late=\(.value.late)"' /var/lib/magneto-api/state.json
```

- P2 (optional, only with Helder's own OK). Back up first. If `bills.json` does not exist yet, the backup step fails; Helder decides whether to create the file. Bots don't. After the row `{"start":"2026-10-11","end":"2026-11-10","billed_kwh":347,"amount_due_eur":77.55,"label":"EDP 2026-11"}` is added, expect `days` 31, `billed_eur` 65.62, `other_charges_eur` 11.93.

```bash
sudo cp -p /etc/magneto-api/bills.json /etc/magneto-api/bills.json.bak-v170
```

Add the row above to /etc/magneto-api/bills.json yourself (only with your own OK), then run:

```bash
curl -sS -H "Authorization: Bearer $MAGNETO_API_TOKEN" http://192.168.68.109:8000/telemetry/mystique/energy/bill-check | jq '.bills[] | select(.label=="EDP 2026-11")'
```

## 7.3 Off the Pi (Helder's desktop or the box)

- P4. On Helder's desktop or the box, not on the Pi: save the verbatim P1 output as `v170-p1.txt`, then run this from the PR branch checkout. On Windows PS 5.1, `py -3` can replace `python3`. The command has no quotes, so it pastes as-is.

```bash
python3 tools/bill_window_pack.py --p1 v170-p1.txt --start 2026-10-11 --end 2026-11-10 --billed-kwh 347 --billed-eur 65.60 --q1 yes --q2 yes
```

- P5. Paste P0, P0b, P1, and P4 (and P2 if run) back as **verbatim** blocks. Reconstructed text must be labelled as such.

## STOP

Helder stops and reports. No retries, no edits.

- S-1. No T-1 boundary snapshot within ±2 days of 2026-10-11 or of 2026-11-11.
- S-2. Any step asks to write state.json, restart the service, copy code to the Pi, or touch Mosquitto, HA, or Mystique.
- S-3. A decrease between consecutive snapshots. (snapshots dated 2026-10-10 to 2026-11-11; changes involving 9 Oct or 12 Nov are listed under reported_only and are not a STOP).
- S-4. A snapshot's `t` is earlier than 23:45 on the day before its key, or not before 00:00 on the day after its key (local). The 900 s carry window is `CARRY_OVER_S` (`app/energy_today.py:21`). (snapshots dated 2026-10-10 to 2026-11-11; changes involving 9 Oct or 12 Nov are listed under reported_only and are not a STOP).
- S-5. |kwh_T1 − 347| > 30 kWh: scope or meter question first (Q2, E-7).
- S-6. Any output contains a token or secret: stop, don't paste it.
- S-7. `jq` is absent: stop; no package install.
