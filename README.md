# magneto-api

QE CyberHome **FastAPI gateway** on Magneto (Raspberry Pi).

Architecture lock: [`asteroid-m@ceabf2b`](https://github.com/hcm1989/asteroid-m/blob/ceabf2b/contracts/architecture.md) — Next.js / Tauri → **FastAPI only** → HA + MQTT. Clients never talk to Mosquitto, HA, or ESPs directly.

## v1.06 — one read-only Sentinel inputs snapshot (served 0.102.0)

`GET /telemetry/sabretooth/sentinel/inputs` returns Sabretooth status plus K1–K9, manual and auto in one lock-consistent read. It uses the same bearer token as every leaf (401 without it).

```json
{"status": "online", "status_link_down": false,
 "leaves": {"k1": "ON", "k2": "OFF", "k3": "OFF", "k4": "OFF", "k5": "OFF", "k6": "OFF", "k7": "OFF", "k8": "OFF", "k9": "OFF", "manual": "ON", "auto": "OFF"},
 "link_down": [], "mqtt_down_for_s": null, "as_of_t": 1792170000.4}
```

It mirrors the single routes:
- a leaf never seen is `null` (the route says 503);
- a leaf seen while the MQTT link is down longer than `MAGNETO_LINK_GRACE_S` is `null` and named in `link_down` (the route says 504);
- `mqtt_down_for_s` follows `/health`.

It is always 200 when authorized. There are no new topics and no publish; every existing response is byte-identical. Tests: `tests/test_sentinel_inputs.py`. pyproject stays 0.11.0.

## v1.02 — server time in the dry-run summary (served 0.101.0)

`GET /loadshed/dryrun/summary` gains three keys, **appended after** `since_boot_partial`. All earlier keys keep the same values and order (golden-bytes test against v0.100), and `/loadshed/dryrun` is unchanged.

- `now`: local ISO 8601 with offset, in `MAGNETO_TZ`, same format as `last_would_shed.at`.
- `now_t`: epoch float, same unit as `last_would_shed.t`.
- `today_elapsed_s`: whole seconds (rounded) since local midnight. This is real elapsed time: on the 25 h day the repeated hour counts twice, and on the 23 h day the skipped hour counts nothing. Clients can derive partial-today from `days[0].covered_s / today_elapsed_s`.

The values come from the single wall-clock read that also picks the day keys, so `now`, `today_elapsed_s` and `days[0].day` always agree. Values are raw and never clamped: within 5 s of a wall jump `covered_s` can exceed `today_elapsed_s` (clients clamp, and `since_boot_partial` turns true on the next tick).

Unchanged: no MQTT change, zero command path, Bearer auth, GET only, no new deps. `pyproject.toml` stays `0.11.0`.

## v0.100 — load-shed DRY-RUN daily summary (read-only)

`GET /loadshed/dryrun/summary` (Bearer, GET only) reports **today and yesterday** as local days in `MAGNETO_TZ` (default Europe/Lisbon). Day keys are DST-safe: `day_s` is 82800 / 86400 / 90000.

For each day:
- `would_shed` and `would_restore` counts, with `{total, by_k}`;
- `last_would_shed` (`k`, `t`, `at` with UTC offset, `w`);
- `covered_s`;
- `held_s` per reason: `no_table`, `link_down`, `sabretooth_offline`, `mode_manual`, `mode_unknown`, `power_stale`, `flap_cap`.

The top level carries `tz`, `mode`, `dryrun: true`, the overall `last_would_shed` and `since_boot_partial`. If the zone cannot be loaded the route answers 503 `timezone unavailable`.

- **Source:** `app/loadshed_summary.py` (stdlib + `app.loadshed_config` only), fed on the existing 5 s events tick. Counts come from the events the engine returns.
- **Held time:**
  - It is monotonic dt, capped at 10 s, booked to the engine's `held_reason` at the previous tick. This covers flap_cap, which `/loadshed/dryrun` shows as `gate: "ok"`.
  - It is split at local midnight.
  - Restart downtime, `off` and `boot` are never booked; the first tick after boot books nothing.
  - A wall-clock jump of more than 60 s resets the counts and sets `since_boot_partial`.
- **Persistence:** optional `state.json` key `loadshed_summary` (`schema_version` stays 1), saved by the existing 60 s saver and the final flush. On load it keeps only today and yesterday, requires the same tz, valid K names, totals equal to the sum of `by_k`, and `held_s`/`covered_s` no larger than `day_s`; anything else drops the section. A crash loses at most 60 s of counts.
- **Unchanged:**
  - The `/loadshed/dryrun` body is byte-identical (tested).
  - There is no MQTT change and zero command path; all four no-publish proofs stay.
  - No new deps.
- **Version:** served version `0.100.0`; `pyproject.toml` stays `0.11.0`.

## v0.98a — load-shed DRY-RUN ("would shed" only)

**ZERO command path.** magneto-api never publishes: the MQTT client is wrapped in `SubscribeOnlyClient` (`app/mqtt_subscribe_only.py`: subscribe + messages only, no Last Will, allow-listed exact topics). No relay topics, no new topics, no firmware/ENABLE_RELAYS change. Web/desktop show nothing yet.

- `MAGNETO_LOADSHED` = `off` (default) | `dryrun`. Any other value is **treated as off** with one warning and `config_error:"bad_mode"` (a typo must not crash-loop the monitoring gateway, and no value can mean live).
- `MAGNETO_LOADSHED_TABLE` (default `/etc/magneto-loadshed.json`; template `deploy/magneto-loadshed.example.json`). Missing/empty table → `held: no_table` (never decides); invalid → also `config_error:"bad_table"`. Read when the mode/path changes (restart to reload edits).
- Evaluator `app/loadshed.py` (pure, deterministic, stdlib only) runs on the 5 s events tick, fed from the existing cache: live `power_w` (12 s TTL), Sentinel `k1..k9`, `manual`/`auto`, Sabretooth `status`.
- Trigger = v0.92 on `power_w`: raise ≥ 3105 W held 10 s (gap > 6 s breaks the run); clear < 2760 W held 60 s; latched in between.
- Gates (first failing wins; DO NOTHING — set frozen, timers reset): `no_table`, `link_down`, `sabretooth_offline` (status not online since link-up, or any Sentinel leaf missing), `mode_manual`, `mode_unknown` (both ON / both OFF / missing), `power_stale` (no live `power_w` within the 12 s TTL — live V and I do **not** bypass it; restores hold too).
- S = V·I fallback is **inert** in v0.98a: it may only apply when `power_w` is live but missing/invalid, and the cache cannot hold that state (an invalid `power_w` payload is rejected before it is cached or stamped live), so V/I never raise, restore or open the gate.
- One step at a time in `shed_order`, **15 s** settle, a further step only while still ≥ 3105; restore in reverse order only inside a fresh ≥ 60 s clear run, **120 s** apart, honouring `min_off_s` / `min_on_s`; max **6** would-sheds per rolling hour (`held: flap_cap`). The would-shed set is never persisted (restart = empty).
- Events in `GET /events` under key `loadshed`: `would_shed` `{k, slot, by:"W", w, held_s, k_input, n_shed, dryrun:true}`, `would_restore` `{k, slot, w, off_s, k_input, n_shed, dryrun:true}`, `held` `{reason}` (only when the reason changes), `ready`. `k_input` is the Sentinel input as observed, not contactor feedback. Restored (state.json) loadshed events keep only `t/key/state`.
- `GET /loadshed/dryrun` (Bearer, 401 first; GET only): `{mode, config_error, table_n, gate, raised, by, value, would_shed, sheds_last_hour, dryrun:true}`.
- FastAPI served version **0.98.0** (`pyproject.toml` left at 0.11.0). No dependency changes; the test fake broker is stdlib-only (`tests/fake_broker.py`, 127.0.0.1).

## v0.75 — bill balance-check

`GET /telemetry/mystique/energy/bill-check` (Bearer). Compares Helder's EDP bill inputs to **our** period kWh from daily Lisbon-midnight snapshots of Mystique `energy_wh` — **no new MQTT topics**, no write API, no VAT/IEC/DGEG/CAV.

- **Prices** (2% already included; EDP Simples 3.45 kVA; FT2026 K3426/340032072964): `0.1638` €/kWh and `0.2833` €/day. Formula: `eur = round_half_up(kWh×0.1638) + round_half_up(days×0.2833)` (per term to the cent).
- **Snapshots:** optional `energy_snapshots` in `state.json` (`schema_version` stays **1**). Only **accepted** LIVE readings (confirm-before-accept below) are fed to the snapshot hook. On the first accepted LIVE of local date D: within 15 min after Lisbon midnight → that Wh (`late=false`); else if last accepted LIVE before midnight was ≤15 min old at midnight → carry (`late=false`); else late snap. No interpolate/back-fill. **Clock rule:** accept new date D if no snaps yet or `D ≤ newest_nonfuture + 62` days; else skip (log once). After **3 consecutive advancing** skipped local dates, accept again (NTP / long outage). Age-prune vs **current local date** only when that date is within 62 days of newest non-future; hard count cap **431** (drop furthest-future first). Future keys kept, ignored on read. **Limitation:** a forward jump of 2–62 days can still store that date and block a later real snap for it (never overwritten). Corrupt key/entries dropped with one warning; **salvaged on load even when `saved_at` is stale (>24 h) or other sections fail**. New snaps trigger an immediate state save.
- **Confirm-before-accept (energy_today):** the v0.73 **cumulative** `MAGNETO_ENERGY_MAX_KW` gate (vs day start / last_distinct) is unchanged. A decrease or gate reject is held as a pending candidate (baseline unchanged; warning rate-limited 60 s). Confirmation needs **≥3 consistent readings spanning ≥10 minutes**, with the candidate cap measured **cumulatively from the first pending value**. Gap ≥15 min since the last pending reading **expires** the candidate. `since` is clamped to local day start when a reset confirms across midnight. Any reading the cumulative gate accepts cancels the candidate. Snapshots never use an unconfirmed candidate; a first accept after the midnight window is `late=true`.
- **Bills file:** `MAGNETO_BILLS_PATH` (default `/etc/magneto-api/bills.json`, mode 0644, not secret). Shape: `{"bills":[{"start":"YYYY-MM-DD","end":"YYYY-MM-DD","billed_kwh":N,"amount_due_eur":N,"label"?}]}`. Strict `YYYY-MM-DD` only. Bounds: dates in `[2020-01-01, 2100-12-31]`, period ≤ 400 days, `0 ≤ billed_kwh ≤ 100000`, `|amount_due_eur| ≤ 1e6`. Max file size **256 KiB**; a directory at the path → `bills invalid`. Missing → `503` `no bills yet`. Bad JSON / top level / oversized → `503` `bills invalid`. Bad/overflowing row → that row `invalid` only (endpoint stays 200).
- **Per bill:** `days=(end−start)+1`. `our_kwh = snap(end+1)−snap(start)` whole kWh. Status order: `invalid` → `unknown` (missing start snap when start is already past; missing end snap; counter down) → `pending` (end+1 after today / today with no end snap yet, and start snap present or start not yet past) → `partial` → `ok`. Deltas/euros via Decimal (euros to 0.01; kWh int when whole else 0.001). `verdict` = `within tolerance` if `|delta_kwh|≤2`, else `check`. `amount_due` reference only + `other_charges_eur`.
- **Errors:** 401 → 503 `no bills yet` → 503 `bills invalid`. **No** 504 on this route.
- FastAPI served version **0.75.0**. `pyproject.toml` / `requirements.txt` untouched.

## v0.73 — energy today

`GET /telemetry/mystique/energy/today` (Bearer). Whole-**kWh** today (and yesterday when known) from Mystique’s existing `energy_wh` leaf — **no new MQTT topics**, read-only.

- **Quantize:** round `energy_wh` to the nearest **1000 Wh** before any math (Ea+ moves in 1 kWh steps — mystique@`b015ae7` `pubFloat(..., raw*1000, 0)`; IEEE-754 float is exact only to 2²⁴ Wh).
- **Timezone:** `MAGNETO_TZ` (default `Europe/Lisbon`) via stdlib `zoneinfo`. A day is `[local midnight, next local midnight)` (DST 23 h / 25 h). `day_start` / `as_of` are ISO-8601 with an explicit UTC offset. Bad/missing zone → `503` + error log.
- **Baseline:** first **LIVE** (`retain=0`) reading at/after local midnight. Restored values never count. If the last persisted live was within **15 min** before midnight, use it with `partial=false`; otherwise `partial=true` and `since=HH:MM` local.
- **Yesterday:** `(start_today − start_yesterday) / 1000` whole kWh + `yesterday_partial`, only if the stored day is exactly the previous local calendar day; else `yesterday_kwh=null`. If midnight carry-over was not within 15 min, `yesterday_partial=true`.
- **Plausibility:** `MAGNETO_ENERGY_MAX_KW` default **5** (contracted 3.45 kVA). Cap = `MAX_KW × window + 1000 Wh` (one Ea+ step) from baseline or last **distinct** value, with a **15 min** minimum window — never sample-to-sample. Reset (value down) or implausible jump → re-baseline, `partial=true`, warning log. **No** new HEALTH event kind.
- **Carry-over error:** at most `MAX_KW × 0.25 h` = **1.25 kWh** at the default. Quantization ±1 kWh; at ~220 W the card moves about every **4.5 h**.
- **Persistence:** optional `energy_day` object in `state.json`, still `schema_version: 1` (v0.72 loaders ignore unknown keys; v0.72 save drops the key). Downgrade-safe.
- **Errors (keep order):** 401 → 503 `no energy_wh yet` → **504** `energy_wh stale: …` (link / TTL / restored; no body) → 503 `no energy today yet` (no baseline / bad tz). **504 beats waiting** — same precedence as other Mystique telemetry (err/stale > waiting).
- FastAPI served version **0.75.0** (was 0.73.1). `pyproject.toml` / `requirements.txt` untouched (zoneinfo is stdlib).

## v0.72.1 — `now_w` null until first live

`GET /telemetry/mystique/power/history` returns `now_w: null` until the first **LIVE** (`retain=0`) `power_w` after process start; then `now_w` is the last live sample. Restored history still fills `samples` / `min_w` / `max_w`. Clients (web/desktop) render null as `—`.

## v0.72 — API state persistence

Optional durable JSON at `MAGNETO_STATE_PATH` (systemd `StateDirectory=magneto-api` → `/var/lib/magneto-api/state.json`). Saves the **six TTL leaves** (`power_w`, `voltage_v`, `current_a`, `frequency_hz`, `energy_wh`, `dht`) as `{raw payload string, t_live_wall}`, plus `power_history` and `events` (v0.91: and `power_peak`). `schema_version: 1`. Atomic write (temp + fsync + `os.replace` + dir fsync) via `asyncio.to_thread`, mode **0600**, every **60 s** (skip if unchanged) and on clean shutdown. In practice the skip does not fire, because `saved_at` is part of the fingerprint (see v1.80 `GET /state/persist`, `skipped_unchanged`). Load runs in lifespan **before** the MQTT worker's first connect.

**Discard guards:** `saved_at > now + 60 s` or `now − saved_at > 24 h` → drop file, one warning. Corrupt / partial / schema / type errors drop that section or the whole file with one warning. Write errors: rate-limited warning, unlink temp, keep old file; never crash. **Negative restored ages** (clock stepped backwards) are **clamped to 0** — restored leaves stay 504 regardless. Helder does **not** enable `systemd-time-wait-sync`; the 60 s / 24 h guards cover wild clocks. Pi RTC: unknown.

**Restored TTL leaves:** never stamp `_live_at`. After link check, 504 `"{leaf} stale: restored, last update N s ago"` (never 200). Order unchanged: **401 → 503 → 504 link → 504 TTL**. Restore appends **no** events. History pruned to 3600 s / 1800 (v0.89); events capped at 200.

**Retained replay vs restored (raw strings, not floats):** equal raw → keep restored age; different → clear restored → existing `retained value, age unknown`. **dht** keeps restored age only if **both** temperature and humidity match. Comment/README: *the true age is at most the restored age, so it can only overstate staleness*.

**Events (Q1):**
- Leaves: may seed `logged stale` from a restored open `stale` so the first **LIVE** (`retain=0`) closes with `fresh`. Do **not** seed seen-live from the log. Restored leaves count as never-live for the TTL checker (no new `stale` until live once). **Gap:** a device that died while the API was down logs nothing until it has been live once.
- MQTT: an open restored `down` closes with `up` at the first SUBACK; `dur_s` includes API downtime — **v0.72 exception** to “first connect is not an up”. If the restart happens while the broker is still down, do **not** log a second `down` (the open restored down stays the single episode).
- Devices: v0.70 silent baseline on first message after connect unchanged. Restored online/offline rows are **history only** (no baseline / dedupe seed).

**`boot_t`:** this process's start (`time.time()` at import). Restored events may have `t` **before** `boot_t`. (Dropped the old “process restart clears the log” line.)

**`now_w`:** v0.72.1 returns `null` until the first LIVE `power_w` after process start (see section above). Web/desktop v0.72.1 accept null and render `—`.

FastAPI served version **0.75.0**. `pyproject.toml` / `requirements.txt` untouched.

## v0.70 — black-box event timeline

`GET /events?limit=N` (Bearer, 401 first; `limit` int 1–200, default 200). In-memory `collections.deque(maxlen=200)` of HEALTH transitions `{t, key, state, dur_s?}` logged only on state change per key. Empty → `503` `{"detail":"no events yet"}`. **200:** `{"boot_t": <epoch>, "events":[...]}` newest first. **No** 504. `boot_t` is this process start; with v0.72 persistence, restored events may predate `boot_t`. FastAPI served version was **0.70.0** (now **0.75.0**). `pyproject.toml` left alone.

| key | states | notes |
| --- | --- | --- |
| `mqtt` | `down` / `up` | `down` only after link down ≥ `MAGNETO_LINK_GRACE_S` (default 15 s), `t` = down-since wall; `up` only if a `down` was logged, with `dur_s`. Flaps shorter than grace are not logged. First connect is not an `up` — **except v0.72:** an open restored `down` closes with `up` on first SUBACK (`dur_s` includes API downtime). |
| `power_w` `voltage_v` `current_a` `frequency_hz` `energy_wh` `dht` | `stale` / `fresh` | Background tick 5 s; same TTL as the routes (`MAGNETO_STALE_TTL_S`, default 30; v0.90: `power_w` uses `MAGNETO_POWER_STALE_TTL_S`, default 12). Live stamps only (`retain=0`). Never-seen-live → no event. |
| `sabretooth` `apocalypse` | `online` / `offline` | Silent baseline on retain=1 **or** first message per key after each link-up (covers retain=0 replays); later LIVE changes only. A flip that reverses within **10 s** is dropped as a pair (neither logged). Retained LWT after a cut refreshes baseline with no event. |

**Suppression:** while the MQTT link is down (from the moment it drops, including the grace window), leaf stale/fresh events are suppressed. A leaf whose stale was suppressed logs **no** `fresh` on recovery. After link up, each leaf's TTL clock restarts at `up_t` (catches "Mystique dead but broker back"). A leaf already logged `stale` before the cut keeps that state and logs `fresh` when live data returns. Net: a broker cut > 15 s with healthy devices → exactly one `mqtt down` + one `mqtt up (dur)` and no leaf events. **Sentinel:** no events (door values never logged).

## v0.91 — today's peak power

`GET /telemetry/mystique/power/peak` (Bearer, 401 first). Today's (`MAGNETO_TZ`, default Europe/Lisbon, local calendar day) highest **live** `power_w` and when it happened. Empty / new day → `503` `{"detail":"no power peak today yet"}`. **No** 504 link/TTL (past data stays valid during outages).

**200:** `{"day":"2026-10-15","tz":"Europe/Lisbon","peak_w":3184.0,"peak_t":<epoch>,"peak_at":"2026-10-15T19:41:05+01:00","hhmm":"19:41"}`.

- **Samples:** same gate as the v0.69 history — live (`retain=0`), parsed, finite. Retained replays never count. For the peak only: values `< 0` or `> PEAK_MAX_W` (**10000 W**) are ignored, and the **first live `power_w` after each MQTT link-up is skipped** (guards brokers that replay retained payloads with `retain=0`). Ties keep the earliest time.
- **Day:** keyed by the local date (DST-safe: 23 h / 25 h days); the reset is lazy at local midnight (on the next sample or read).
- **Persistence:** optional `power_peak` key `{tz, day, w, t}` in `state.json` (`schema_version` stays 1). Restored only if it is today, same tz, `t` inside its day and not in the future, `0 ≤ w ≤ 10000`; merged by max, so a restore can neither lower nor inflate the peak. A new peak triggers a state save at most once per **30 s** (plus the usual 60 s / shutdown saves).
- No MQTT or dependency changes. FastAPI served version **0.91.0** (`pyproject.toml` left at 0.11.0). Deploy the API before web/desktop v0.91.

## v0.90 — power_w stale TTL for the ~2 s cadence

Mystique publishes `power_w` every ~2 s since v0.89 (`mystique@cce003d` `lib/poll_sched/poll_sched.h:18` `kPowerMs = 2000`), so `power_w` gets its own, tighter TTL. Other leaves are unchanged.

- **Env `MAGNETO_POWER_STALE_TTL_S`**, seconds, default **12**. An invalid or non-finite value falls back to `12`. `0` or less disables staleness for `power_w` only.
- **Global `MAGNETO_STALE_TTL_S`** (default 30) still covers voltage, current, frequency, energy and DHT. `MAGNETO_STALE_TTL_S <= 0` still disables **every** leaf, including `power_w`.
- **Same TTL everywhere:** the `/telemetry/mystique/power` 504 (`power_w stale: last update N s ago (ttl 12 s)`) and the `power_w` `stale` / `fresh` events (and so the web/desktop fault ticker) both use it. A stale event is logged between TTL and TTL + 5 s (event tick).
- **Why 12 s:** one failed Modbus read blocks ≈ 1.77 s (2 × (800 ms timeout + 80 ms gap + TX), `mystique` `src/modbus_power.cpp:12-13, 73-137`), under the 2 s tick. Gaps: 1 miss ≈ 4 s, 2 ≈ 6.2 s, 3 ≈ 8.2 s, 4 ≈ 10.2 s. 12 s tolerates 4 consecutive dropped reads before flagging.
- **Unaffected:** `/telemetry/mystique/ingest` raw `live_age_s`, the web/desktop offline banner (120 s / 60 s on the freshest Mystique leaf), the ingest line (energy age vs 30 s), and the €/h line (hidden on the API 504, so it follows the new TTL with no client change).
- No MQTT or dependency changes. FastAPI served version **0.90.0** (`pyproject.toml` left at 0.11.0).

## v0.69 — Mystique power history

`GET /telemetry/mystique/power/history` (Bearer, 401 first). In-memory `collections.deque(maxlen=1800)` (v0.89: ≈ 1 h @ ~2 s; was 720) of `(t, w)` appended only on **live** MQTT `power_w` (`retain=0`), under the existing cache lock. Prunes samples older than **3600 s** on read. Empty → `503` `{"detail":"no power_w history yet"}`. **200:** `{"window_s":3600,"samples":[[t,w],...]` (oldest first), `"min_w"`, `"max_w"`, `"now_w"}`. **No** 504 link/TTL on this route. v0.72 persists the buffer across restarts. FastAPI served version **0.75.0** (`pyproject.toml` left at 0.11.0).


## Endpoints

| Method | Path | Auth | Behavior |
| --- | --- | --- | --- |
| `GET` | `/health` | none | `200` `{"status":"ok"}`; v0.54 adds `"mqtt":"up"\|"down"` and `"mqtt_down_for_s"` (see v0.54) |
| `GET` | `/telemetry/mystique/power` | Bearer | MQTT `qe/asteroid-m/mystique/power_w` → `{"power_w": N}` |
| `GET` | `/telemetry/mystique/snapshot` | Bearer | v1.13 the five Mystique leaves in one read → `leaves` + `stale` + `link_down` (always 200; see v1.13) |
| `GET` | `/telemetry/mystique/energy/snapshot?days=N` | Bearer | v1.19 `/energy/today` + `/energy/hours` + `/energy/days?days=N` in one read → `parts` + `unavailable` + `stale` + `link_down` (always 200; see v1.19) |
| `GET` | `/events` | Bearer | v0.70 HEALTH transition log → `boot_t` + `events` (cap 200; newest first; no 504) |
| `GET` | `/telemetry/mystique/power/peak` | Bearer | v0.91 today's peak live power_w → `day`/`tz`/`peak_w`/`peak_t`/`peak_at`/`hhmm` (503 before first; persisted; no 504) |
| `GET` | `/telemetry/mystique/power/history` | Bearer | v0.69/v0.72 live samples → `window_s`/`samples`/`min_w`/`max_w`/`now_w` (cap 1800 since v0.89; persisted; no 504) |
| `GET` | `/telemetry/mystique/power/stats` | Bearer | v1.61 window stats over the power_w ring → `samples`/`coverage`/`w`/`last`/`api_mqtt` (`window_s` 60–3600, default 3600; 503 when the window is empty; no 504) |
| `GET` | `/telemetry/mystique/voltage` | Bearer | MQTT `qe/asteroid-m/mystique/voltage_v` (@`asteroid-m@08b1675`) → `{"voltage_v": N}` |
| `GET` | `/telemetry/mystique/current` | Bearer | MQTT `qe/asteroid-m/mystique/current_a` (@`08b1675`) → `{"current_a": N}` |
| `GET` | `/telemetry/mystique/frequency` | Bearer | MQTT `qe/asteroid-m/mystique/frequency_hz` (@`08b1675`) → `{"frequency_hz": N}` |
| `GET` | `/telemetry/mystique/energy` | Bearer | MQTT `qe/asteroid-m/mystique/energy_wh` (@`08b1675`, scale `d54092c`) → `{"energy_kwh": N, "energy_wh": N}` |
| `GET` | `/telemetry/mystique/energy/today` | Bearer | v0.73 whole-kWh today/yesterday |
| `GET` | `/telemetry/mystique/energy/bill-check` | Bearer | v0.75 bills.json vs midnight snapshots |
| `GET` | `/telemetry/mystique/energy/months?months=N` | Bearer | v1.64 calendar-month kWh from midnight `energy_wh` snapshots (`months` 1–13, default 12; 503 `no energy snapshots yet`; no 504; see v1.64) |
| `GET` | `/telemetry/sabretooth/status` | Bearer | MQTT `qe/asteroid-m/sabretooth/status` (@`3141b0b`) → `{"status":"online"\|"offline"}` |
| `GET` | `/telemetry/sabretooth/link-health` | Bearer | v1.44 Sabretooth link health from the same status topic → `state` + transitions / time per 1 h and 24 h window + `totals` + `api_mqtt` (always 200; memory only; see v1.44) |
| `GET` | `/telemetry/sabretooth/dht` | Bearer | MQTT DHT temp/humidity (@`a9bf6e1`) → `{"temperature_c": N, "humidity_pct": N}` |
| `GET` | `/telemetry/sabretooth/sentinel/door` | Bearer | MQTT `.../sentinel/door` → `{"door":"OPEN"\|"CLOSED"}` |
| `GET` | `/telemetry/sabretooth/sentinel/manual` | Bearer | MQTT `.../sentinel/manual` → `{"manual":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/auto` | Bearer | MQTT `.../sentinel/auto` → `{"auto":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/cmd-230v` | Bearer | MQTT `.../sentinel/cmd-230v` → `{"cmd_230v":"ON"\|"OFF"}` (JSON key underscore) |
| `GET` | `/telemetry/sabretooth/sentinel/d1` | Bearer | MQTT `.../sentinel/d1` (@`asteroid-m@44702c4`) → `{"d1":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d2` | Bearer | MQTT `.../sentinel/d2` (@`asteroid-m@44702c4`) → `{"d2":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d3` | Bearer | MQTT `.../sentinel/d3` (@`asteroid-m@44702c4`) → `{"d3":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d4` | Bearer | MQTT `.../sentinel/d4` (@`asteroid-m@44702c4`) → `{"d4":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d5` | Bearer | MQTT `.../sentinel/d5` (@`asteroid-m@44702c4`) → `{"d5":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d6` | Bearer | MQTT `.../sentinel/d6` (@`asteroid-m@44702c4`) → `{"d6":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d7` | Bearer | MQTT `.../sentinel/d7` (@`asteroid-m@44702c4`) → `{"d7":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d8` | Bearer | MQTT `.../sentinel/d8` (@`asteroid-m@44702c4`) → `{"d8":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/d9` | Bearer | MQTT `.../sentinel/d9` (@`asteroid-m@44702c4`) → `{"d9":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/kb` | Bearer | MQTT `.../sentinel/kb` (@`asteroid-m@44702c4`) → `{"kb":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k1` | Bearer | MQTT `.../sentinel/k1` (@`asteroid-m@44702c4`) → `{"k1":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k2` | Bearer | MQTT `.../sentinel/k2` (@`asteroid-m@44702c4`) → `{"k2":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k3` | Bearer | MQTT `.../sentinel/k3` (@`asteroid-m@44702c4`) → `{"k3":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k4` | Bearer | MQTT `.../sentinel/k4` (@`asteroid-m@44702c4`) → `{"k4":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k5` | Bearer | MQTT `.../sentinel/k5` (@`asteroid-m@44702c4`) → `{"k5":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k6` | Bearer | MQTT `.../sentinel/k6` (@`asteroid-m@44702c4`) → `{"k6":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k7` | Bearer | MQTT `.../sentinel/k7` (@`asteroid-m@44702c4`) → `{"k7":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k8` | Bearer | MQTT `.../sentinel/k8` (@`asteroid-m@44702c4`) → `{"k8":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/k9` | Bearer | MQTT `.../sentinel/k9` (@`asteroid-m@44702c4`) → `{"k9":"ON"\|"OFF"}` |
| `GET` | `/telemetry/sabretooth/sentinel/id1` | Bearer | MQTT `.../sentinel/id1` (@`asteroid-m@44702c4`) → `{"id1":"ON"\|"OFF"}` |
| `GET` | `/telemetry/apocalypse/status` | Bearer | MQTT `qe/apocalypse/status` (@`asteroid-m@6eed42b`) → `{"status":"online"\|"offline"}` |

- Bind: **192.168.68.109:8000**
- Auth: static `MAGNETO_API_TOKEN` (env on Pi; never commit)
- MQTT: subscribe + cache retained leaves. **No new topics.**
- Process: **systemd** (`deploy/magneto-api.service`)

If a telemetry cache is empty: `503`.

v0.50: the six periodic routes (Mystique power / voltage / current / frequency / energy, Sabretooth DHT) return `504` when their last live value is older than `MAGNETO_STALE_TTL_S` (default 30 s; v0.90: power uses `MAGNETO_POWER_STALE_TTL_S`, default 12 s) or is retained-only since (re)connect — see the v0.50 section.

v0.54: all 32 telemetry routes return `504` `"<leaf> stale: mqtt link down N s (grace G s)"` once the API's own MQTT link has been down longer than `MAGNETO_LINK_GRACE_S` (default 15 s; `<= 0` = exact v0.50); `/health` adds `mqtt` / `mqtt_down_for_s` — see the v0.54 section.

v0.19 adds four Sentinel hello leaves only (door / manual / auto / cmd-230v). Keeps v0.16 status + DHT. Freeze context: `asteroid-m@44702c4` (+ architecture `ceabf2b`).

v0.23 adds one read-only leaf: `GET /telemetry/apocalypse/status` from `qe/apocalypse/status` (`online`|`offline`, retain, QoS 1, birth + LWT; frozen `asteroid-m@6eed42b`; published by `apocalypse@35bb688` via the existing Magneto Mosquitto). Same shape and 503 behavior as Sabretooth status (v0.16 pattern `3141b0b`, v0.19 pattern `44702c4`); architecture `ceabf2b`. No staleness logic — the LWT is the truth. Payloads other than `online`/`offline` are logged and ignored. Empty cache → `503` `{"detail":"no apocalypse status yet"}`.

v0.26 adds four read-only Mystique routes, one per frozen leaf (Mystique v0.7 freeze `asteroid-m@08b1675`; energy_wh scale amend `asteroid-m@d54092c` — raw×1000, value in **Wh**; architecture `ceabf2b`). Same pattern as `/telemetry/mystique/power`:

| Route | 200 | Empty cache → `503` |
| --- | --- | --- |
| `/telemetry/mystique/voltage` | `{"voltage_v": 230.15}` | `{"detail":"no voltage_v yet"}` |
| `/telemetry/mystique/current` | `{"current_a": 1.234}` | `{"detail":"no current_a yet"}` |
| `/telemetry/mystique/frequency` | `{"frequency_hz": 50.01}` | `{"detail":"no frequency_hz yet"}` |
| `/telemetry/mystique/energy` | `{"energy_kwh": 6120.801, "energy_wh": 6120801.0}` | `{"detail":"no energy_wh yet"}` |

- `energy_kwh = round(energy_wh / 1000, 3)` (matches HA v0.8); raw `energy_wh` also returned.
- Parse rule (same as `power_w`): payload stripped, `float()`; non-numeric → warning `ignore non-numeric <leaf> payload: %r`, dropped, last good value kept. No NaN/inf guard (same as `power_w`).
- `401` for missing/wrong bearer (unchanged `require_bearer_token`). Subscribed at QoS 1 in the existing loop; no new topics, no writes.

v0.29 adds four read-only Sentinel input routes, `d1`–`d4`, on top of the v0.19 four (door / manual / auto / cmd-230v). They use existing frozen leaves only (`asteroid-m@44702c4`: `qe/asteroid-m/sabretooth/sentinel/d1` … `d9`, pub only, `ON`\|`OFF`, retain yes, QoS 1; published by Sabretooth v0.13 Sentinel, live16 build). There are no new topics and no Teca freeze. Architecture `ceabf2b`.

| Route | 200 | Empty cache → `503` |
| --- | --- | --- |
| `/telemetry/sabretooth/sentinel/d1` | `{"d1":"ON"}` | `{"detail":"no sentinel d1 yet"}` |
| `/telemetry/sabretooth/sentinel/d2` | `{"d2":"OFF"}` | `{"detail":"no sentinel d2 yet"}` |
| `/telemetry/sabretooth/sentinel/d3` | `{"d3":"ON"}` | `{"detail":"no sentinel d3 yet"}` |
| `/telemetry/sabretooth/sentinel/d4` | `{"d4":"OFF"}` | `{"detail":"no sentinel d4 yet"}` |

- Parse rule (same as manual / auto / cmd-230v): the payload is decoded as UTF-8 (errors replaced), then stripped. It must be exactly `ON` or `OFF` (case-sensitive). Anything else logs the warning `ignore bad sentinel dN payload: %r` and is dropped; the last good value is kept.
- `503` means **missing only** (nothing cached since the process started). There is no staleness TTL or age check. If the broker or Sabretooth goes down, the last cached value keeps being served; use `/telemetry/sabretooth/status` (LWT) for liveness.
- `401` for a missing or wrong bearer (unchanged `require_bearer_token`). Subscribed at QoS 1 in the existing loop; no writes, no `/set`.
- d1–d4 sit on PCF8575 P00–P03 (bench-proven, not affected by the 2026-09-21 silk remap nit; freeze unchanged).

v0.32 adds four more read-only Sentinel input routes, `d5`, `d6`, `d7` and `kb`, using the v0.29 d1–d4 pattern exactly. They use existing frozen leaves only: `d5`–`d7` fall under the `asteroid-m@44702c4` row `qe/asteroid-m/sabretooth/sentinel/d1` … `d9`, and `kb` has its own row `qe/asteroid-m/sabretooth/sentinel/kb`. Both rows are pub only, `ON`\|`OFF`, retain yes, QoS 1. There are no new topics and no Teca freeze. Producer: `sabretooth@56c4e62` (live16, `ENABLE_SENTINEL=1`). Architecture `ceabf2b`. Version `0.32.0` (follows the slice number; the API skipped 0.30 and 0.31).

| Route | 200 | Empty cache → `503` | Pin (chip A `0x20`) |
| --- | --- | --- | --- |
| `/telemetry/sabretooth/sentinel/d5` | `{"d5":"ON"}` | `{"detail":"no sentinel d5 yet"}` | P05 (bit 5) |
| `/telemetry/sabretooth/sentinel/d6` | `{"d6":"OFF"}` | `{"detail":"no sentinel d6 yet"}` | P06 (bit 6) |
| `/telemetry/sabretooth/sentinel/d7` | `{"d7":"ON"}` | `{"detail":"no sentinel d7 yet"}` | P07 (bit 7) |
| `/telemetry/sabretooth/sentinel/kb` | `{"kb":"OFF"}` | `{"detail":"no sentinel kb yet"}` | P04 (bit 4) |

- Parse rule (same as d1–d4): the payload is decoded as UTF-8 (errors replaced), then stripped. It must be exactly `ON` or `OFF` (case-sensitive). Anything else logs the warning `ignore bad sentinel <x> payload: %r` and is dropped; the last good value is kept.
- The JSON key for `kb` is `kb` (no hyphen, so no rename; unlike `cmd-230v` → `cmd_230v`).
- `503` means **missing only**. There is no staleness TTL or age check; the last cached value keeps being served if the broker or Sabretooth goes down. Use `/telemetry/sabretooth/status` (LWT) for liveness.
- `401` for a missing or wrong bearer (unchanged `require_bearer_token`). All 21 topics are subscribed at QoS 1 in the existing loop; no writes, no `/set`.
- P04–P07 were not affected by the 2026-09-21 silk remap (`sabretooth@ac73420` / `6556a1e` only moved P10–P25; the firmware says P00–P07 are proven). The meanings of D5–D7 and KB are not documented, so the names stay neutral.
- `pyproject.toml` still says `0.11.0` (stale; untouched). The served version comes from `FastAPI(version=...)`.

v0.35 adds the last two read-only Sentinel `dN` routes, `d8` and `d9`, using the v0.32 d5–d7 pattern exactly. They use existing frozen leaves only: both fall under the `asteroid-m@44702c4` row `qe/asteroid-m/sabretooth/sentinel/d1` … `d9` (pub only, `ON`\|`OFF`, retain yes, QoS 1). There are no new topics and no firmware change. Producer: `sabretooth@56c4e62` (live16, `ENABLE_SENTINEL=1`); pins per the silk remap `sabretooth#11` `ac73420` (door invert `#12` `9d4cfe3`). Architecture `ceabf2b`. Version `0.35.0` (follows the slice number; the API skipped 0.33 and 0.34). 23 MQTT subscriptions; 23 OpenAPI paths = `/health` + 22 `/telemetry` routes.

| Route | 200 | Empty cache → `503` | Pin (PCF8575 chip A `0x20`) |
| --- | --- | --- | --- |
| `/telemetry/sabretooth/sentinel/d8` | `{"d8":"ON"}` | `{"detail":"no sentinel d8 yet"}` | P17 = A15 (bit 15) |
| `/telemetry/sabretooth/sentinel/d9` | `{"d9":"OFF"}` | `{"detail":"no sentinel d9 yet"}` | P16 = A14 (bit 14) |

- Parse rule (same as d1–d7 / kb): the payload is decoded as UTF-8 (errors replaced), then stripped. It must be exactly `ON` or `OFF` (case-sensitive). Anything else logs the warning `ignore bad sentinel d8 payload: %r` (or `d9`) and is dropped; the last good value is kept.
- `503` means **missing only**. There is no staleness TTL or age check; use `/telemetry/sabretooth/status` (LWT) for liveness.
- `401` for a missing or wrong bearer (unchanged `require_bearer_token`). No writes, no `/set`.
- d8/d9 bench-proven by Helder 21 Sep 2026 on live16 (sabretooth#11 ac73420, #12 9d4cfe3); served from v0.35
- The meanings of D8 and D9 are not documented, so the names stay neutral.

v0.38 adds four read-only Sentinel `kN` routes, `k1`, `k2`, `k3` and `k4`, using the kb / d5–d9 pattern exactly. They use existing frozen leaves only: all four fall under the `asteroid-m@44702c4` row `qe/asteroid-m/sabretooth/sentinel/k1` … `k9` (pub only, `ON`\|`OFF`, retain yes, QoS 1). There are no new topics and no firmware change. Producer: `sabretooth@56c4e62` (live16, `ENABLE_SENTINEL=1`); pins per the silk remap `sabretooth#11` `ac73420` (door invert `#12` `9d4cfe3`). Architecture `ceabf2b`. Version `0.38.0` (follows the slice number; the API skipped 0.36 and 0.37). 27 MQTT subscriptions; 27 OpenAPI paths = `/health` + 26 `/telemetry` routes. k5–k9 and id1 are not served (served from v0.41).

| Route | 200 | Empty cache → `503` | Pin (PCF8575 chip A `0x20`, remapped by `ac73420`) |
| --- | --- | --- | --- |
| `/telemetry/sabretooth/sentinel/k1` | `{"k1":"ON"}` | `{"detail":"no sentinel k1 yet"}` | P15 = A13 (bit 13; was bit 10) |
| `/telemetry/sabretooth/sentinel/k2` | `{"k2":"OFF"}` | `{"detail":"no sentinel k2 yet"}` | P14 = A12 (bit 12; was bit 11) |
| `/telemetry/sabretooth/sentinel/k3` | `{"k3":"ON"}` | `{"detail":"no sentinel k3 yet"}` | P13 = A11 (bit 11; was bit 12) |
| `/telemetry/sabretooth/sentinel/k4` | `{"k4":"OFF"}` | `{"detail":"no sentinel k4 yet"}` | P12 = A10 (bit 10; was bit 13) |

- Parse rule (same as d1–d9 / kb): the payload is decoded as UTF-8 (errors replaced), then stripped. It must be exactly `ON` or `OFF` (case-sensitive). Anything else logs the warning `ignore bad sentinel kN payload: %r` and is dropped; the last good value is kept.
- The firmware publishes k1–k4 exactly like kb: PCF8575 expander inputs, active-LOW asserted → `ON` (not relay-state feedback; relays publish on `…/relay/{00-15}/state`).
- `503` means **missing only**. There is no staleness TTL or age check; use `/telemetry/sabretooth/status` (LWT) for liveness.
- `401` for a missing or wrong bearer (unchanged `require_bearer_token`). No writes, no `/set`.
- k1–k4 bench-proven by Helder 21 Sep 2026 on live16 (P10–P25 matched silk; sabretooth#11 ac73420, #12 9d4cfe3); served from v0.38
- The meanings of K1–K4 are not documented, so the names stay neutral.

v0.41 adds six read-only Sentinel routes, `k5`, `k6`, `k7`, `k8`, `k9` and `id1`, using the kb / k1–k4 pattern exactly. They use existing frozen leaves only, from `asteroid-m@44702c4` `contracts/mqtt.md`: L112 `| qe/asteroid-m/sabretooth/sentinel/k1 … k9 | pub | ON \| OFF | yes | 1 |` and L113 `| qe/asteroid-m/sabretooth/sentinel/id1 | pub | ON \| OFF | yes | 1 |` (L119 exact leaves). There are no new topics and no firmware change. Producer: `sabretooth@56c4e62` (live16, `ENABLE_SENTINEL=1`; all six are in `kLeaves`, `sentinel.cpp` L43–L59); pins per the silk remap `sabretooth#11` `ac73420` and the chip B silk fix `6556a1e` (P18–P25). Architecture `ceabf2b`. Version `0.41.0` (follows the slice number; the API skipped 0.39 and 0.40). 33 MQTT subscriptions; 33 OpenAPI paths = `/health` + 32 `/telemetry` routes. With v0.41 every Sentinel leaf in the freeze is served.

| Route | 200 | Empty cache → `503` | Pin (remapped by `ac73420`) |
| --- | --- | --- | --- |
| `/telemetry/sabretooth/sentinel/k5` | `{"k5":"ON"}` | `{"detail":"no sentinel k5 yet"}` | chip A `0x20` P11 = A9 (bit 9; was bit 14) |
| `/telemetry/sabretooth/sentinel/k6` | `{"k6":"OFF"}` | `{"detail":"no sentinel k6 yet"}` | chip A `0x20` P10 = A8 (bit 8; was bit 15) |
| `/telemetry/sabretooth/sentinel/k7` | `{"k7":"ON"}` | `{"detail":"no sentinel k7 yet"}` | chip B `0x21` P18 = B0 (bit 0; was bit 7) |
| `/telemetry/sabretooth/sentinel/k8` | `{"k8":"OFF"}` | `{"detail":"no sentinel k8 yet"}` | chip B `0x21` P19 = B1 (bit 1; was bit 6) |
| `/telemetry/sabretooth/sentinel/k9` | `{"k9":"ON"}` | `{"detail":"no sentinel k9 yet"}` | chip B `0x21` P20 = B2 (bit 2; was bit 5) |
| `/telemetry/sabretooth/sentinel/id1` | `{"id1":"OFF"}` | `{"detail":"no sentinel id1 yet"}` | chip B `0x21` P25 = B7 (bit 7; was bit 0) |

- Parse rule (same as d1–d9 / kb / k1–k4): decoded as UTF-8 (errors replaced), stripped, must be exactly `ON` or `OFF` (case-sensitive). Anything else logs `ignore bad sentinel <leaf> payload: %r` and is dropped; the last good value is kept.
- The firmware publishes all six exactly like kb: PCF8575 expander inputs, active-LOW asserted → `ON`. k7 / k8 / k9 / id1 are on chip B: if `0x21` does not ACK, they stay `503` (firmware soft-fail), not an API bug.
- `503` means **missing only** (no staleness TTL). `401` for a missing or wrong bearer (unchanged `require_bearer_token`). No writes, no `/set`.
- k5–k9 and id1 bench-proven by Helder 21 Sep 2026 on live16 (P10–P25 matched silk; chip B silk P18–P25 per 6556a1e; sabretooth#11 ac73420, #12 9d4cfe3); served from v0.41. The ID1 (P25) flip is a **required** step of the v0.41 Pi prove, in case the 21 Sep walk did not exercise P25.
- The meanings of K5–K9 and ID1 are not documented, so the names stay neutral.

v0.50 adds a **staleness TTL** on the six periodic routes only. A leaf whose last good **live** value is older than the TTL is no longer served as live. Architecture `ceabf2b`; no new topics, no contract / firmware / HA / web / desktop change; no new dependencies. Version `0.50.0`.

- **Covered (6):** `/telemetry/mystique/{power,voltage,current,frequency,energy}` and `/telemetry/sabretooth/dht`. Their leaves are published every ~10 s unconditionally (v0.89: Mystique `power_w` every ~2 s): contract `asteroid-m@44702c4` `contracts/mqtt.md` L41 / L53 (Mystique "Cadence ~10s") and L71 (DHT "poll ~10 s"); firmware `mystique@b015ae7` `src/modbus_power.cpp` L9 `kPollMs = 10000` (v0.89: power ~2 s), `sabretooth@56c4e62` `src/box_io.cpp` L16 `kDhtPollMs = 10000`. DHT uses the **older** of temperature / humidity.
- **Exempt (26) + `/health`, unchanged:** the 24 Sentinel routes publish on change only plus a snapshot on (re)connect (`sabretooth@56c4e62` `src/sentinel.cpp` L102–L105, L184–L204, L245), so an old value can be legitimately current. Sabretooth status and Apocalypse status are birth + LWT leaves: `offline` is authoritative and `online` stays true until the LWT fires.
- **TTL:** env `MAGNETO_STALE_TTL_S` in seconds, default `30` (3× the 10 s cadence). `0` or less disables staleness (v0.41 behaviour); an invalid or non-finite value falls back to `30`. v0.90: shared by every covered leaf **except `power_w`** (see the v0.90 section).
- **Clock:** `time.monotonic()` (the Pi has no RTC; immune to NTP jumps). A topic is stamped only on a **live** delivery (`message.retain` false) of a **valid** payload; bad payloads are still ignored and do not stamp.
- **Retained messages:** MQTT 3.1.1 retained messages carry no timestamp. The API connects with aiomqtt defaults (MQTT 3.1.1, clean session), so after every API restart or reconnect the broker redelivers each retained value with the retain flag set. Those deliveries update the value but **never** the timestamp, so the age is unknown until the publisher's next live message (≤ ~10 s if it is alive). During a broker / link outage the cache is still kept, and covered values age out.
- **Response:** auth first (`401` / `500` unchanged); empty cache still `503` `no <leaf> yet`; stale → **`504`**.

| State (covered route) | Response |
| --- | --- |
| nothing received since start | `503` `{"detail":"no power_w yet"}` (unchanged) |
| retained value only since (re)start / reconnect | `504` `{"detail":"power_w stale: retained value, age unknown (ttl 30 s)"}` |
| last live update ≤ TTL | `200` (unchanged body) |
| last live update > TTL (publisher off, meter / sensor read fails, broker or link down) | `504` `{"detail":"power_w stale: last update 47 s ago (ttl 30 s)"}` |
| `MAGNETO_STALE_TTL_S=0` | v0.41 behaviour (all six leaves, including `power_w`) |

Leaf names in the detail: `power_w`, `voltage_v`, `current_a`, `frequency_hz`, `energy_wh`, `dht`. The age is rounded to whole seconds.

Unchanged clients render the 504 as a red error (they do not read the body): web v0.48 @ `2661d3d` → `power HTTP 504`, `mystique voltage HTTP 504`, `mystique current HTTP 504`, `mystique frequency HTTP 504`, `mystique energy HTTP 504`, `dht HTTP 504`; desktop v0.49 @ `711aa4d` → `power HTTP 504 Gateway Timeout`, `mystique voltage HTTP 504`, `mystique current HTTP 504`, `mystique frequency HTTP 504`, `mystique energy HTTP 504`, `dht HTTP 504 Gateway Timeout`.

- Expected: right after every API restart / reconnect the six covered cards are `504` "age unknown" for up to one publish cycle (~10 s). Single failed Countis registers (`skip current_a` / `skip energy_wh`) or DHT11 read failures now surface as stale after 30 s.
- Limits: relies on the broker setting the retain flag only for new-subscription deliveries (MQTT 3.1.1 §3.3.1.3). The TTL measures when the API received the value, not when the meter / sensor read it. No MQTT 5 message expiry (publishers are MQTT 3.1.1).

v0.54 adds **MQTT link-down marking** on all 32 telemetry routes. When the API's **own** MQTT session to Mosquitto has been down longer than a grace period, cached values are no longer served as live. Architecture `ceabf2b`; no new topics, no contract / MQTT / HA / firmware / web / desktop change; no new dependencies. Version `0.54.0`.

- **Gap closed:** before v0.54 the worker reconnected every 3 s and never flagged the cache, so with the broker or link down Sabretooth status kept answering `online`, and the 24 Sentinel routes and Apocalypse status kept their last value forever (only the 6 v0.50 covered routes aged out, after 30 s).
- **Link down (definition):** from the moment the worker's session ends (aiomqtt error / disconnect, or the process start before the first connect) until a reconnect where CONNACK **and all 49 SUBACKs (33 before v1.27)** succeeded. Failed reconnect attempts keep the **first-failure** time. Clock: `time.monotonic()` (the same `_clock` as v0.50; no RTC / NTP jumps).
- **Grace:** env `MAGNETO_LINK_GRACE_S` in seconds, default `15`. `0` or less disables the feature: **exact v0.50 behaviour** on all 33 routes, `/health` included. An invalid or non-finite value falls back to `15`. A normal blip (3 s retry wait + connect / subscribe in ms; measured ≤ ~4 s) never reaches it; a Mosquitto restart (~1–2 s, one failed attempt, ~6 s) does not either.
- **Guarded routes (32):** Mystique power / voltage / current / frequency / energy, Sabretooth status, Sabretooth DHT, Apocalypse status, and the 24 Sentinel routes (door, manual, auto, cmd-230v, d1–d9, kb, k1–k9, id1).
- **Order:** auth `401` / `500` (unchanged) → empty cache `503` `no <leaf> yet` (unchanged; also right after start before the first connect) → **link down > grace → `504`** → v0.50 TTL (6 covered routes) → `200`. When both the link and the TTL apply, the **link detail wins**. After a reconnect the retained redelivery restores Sentinel / status / Apocalypse values at once (`200`); the 6 covered routes keep the v0.50 TTL detail until their next live publish (≤ ~10 s), because retained deliveries never stamp.
- **Detail:** `504` `{"detail":"<leaf> stale: mqtt link down N s (grace G s)"}` (N rounded to whole seconds like v0.50; longest detail 57 chars). Leaves: `power_w`, `voltage_v`, `current_a`, `frequency_hz`, `energy_wh`, `dht` (as v0.50), `sabretooth status`, `apocalypse status`, `sentinel <leaf>` (e.g. `sentinel door`, `sentinel cmd-230v`, `sentinel id1`). 503 is not used for this: clients render 503 as "no X yet".
- **`/health`:** still `200` with `status` `"ok"` (process liveness), plus additive fields: `{"status":"ok","mqtt":"up","mqtt_down_for_s":null}` or `{"status":"ok","mqtt":"down","mqtt_down_for_s":N}`. With the grace `<= 0` it is exactly `{"status":"ok"}`.
- **Log:** `MQTT link up (49 topics subscribed)` (33 before v1.27) after every successful connect + subscribe; the existing `MQTT error: …; retry in 3s` on each failure.

| State | 6 covered routes | 26 other telemetry routes | `/health` |
| --- | --- | --- | --- |
| start, before the first connect (empty cache) | `503` `no X yet` | `503` `no X yet` | `mqtt` `down`, seconds since start |
| up, retained only since connect | `504` v0.50 "retained value, age unknown" | `200` | `up`, `null` |
| up, live | `200` | `200` | `up`, `null` |
| down ≤ grace (blip) | `200` (or v0.50 TTL detail if it already applies) | `200` | `down`, N ≤ 15 |
| down > grace | `504` `power_w stale: mqtt link down 16 s (grace 15 s)` | `504` e.g. `sabretooth status stale: mqtt link down 16 s (grace 15 s)` | `down`, N |
| recovered | v0.50 TTL detail until the next live publish, then `200` | `200` at once | `up`, `null` |
| `MAGNETO_LINK_GRACE_S<=0` | exact v0.50 | exact v0.50 | `{"status":"ok"}` |

**Clients unchanged** (web v0.52 @ `34bce8d`, desktop v0.52 @ `ddabef6`): both health parsers read only `status`, so the health card stays green `ok` (byte-identical). Link down > grace: the 6 covered cards are amber with the detail verbatim (v0.51 rule: prefix `<leaf> stale: `, ≤ 160 chars); the other 26 cards are red `<label> HTTP 504` (desktop adds `Gateway Timeout` on status / door / manual / auto / cmd-230v). Web and desktop auto-refresh every 12 s, so a real outage shows within ~27 s.

- Limits: "down" starts when aiomqtt notices. A broker stop / crash on localhost is seen at once; a silent half-open link only via paho's keepalive (60 s, up to ~90 s). "Up" is marked right after the SUBACKs, a few ms before the queued retained messages are processed. If a broker restart loses retained messages (no persistence) the old cache is served again as `200` after the reconnect. Sentinel `OFF` and `HTTP 504` share the same red in the clients (text differs).

## Deploy (Helder only — bots do not apply)

Do not run git inside `/opt/magneto-api`. The only procedure is the frozen prove doc [`docs/v164-prove-steps.md`](docs/v164-prove-steps.md) (stages LAPTOP, PREFLIGHT, BASELINE, BACKUP, INSTALL, RESTART, LIVE, ROLLBACK): staged copy to `cyberhome@192.168.68.109`, LF blob gates, restart of `magneto-api` only, and rollback. This README does not repeat those commands.

## Ready-when (Helder)

```bash
curl -sS http://192.168.68.109:8000/health
TOKEN=…  # same as /etc/magneto-api.env
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/status
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/dht
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/sentinel/door
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/sentinel/manual
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/sentinel/auto
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/sabretooth/sentinel/cmd-230v
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/status' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/dht/temperature' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/dht/humidity' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/sentinel/door' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/sentinel/manual' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/sentinel/auto' -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/sabretooth/sentinel/cmd-230v' -C 1 -W 5
# spot-check Mystique still OK:
curl -sS -H "Authorization: Bearer $TOKEN" \
  http://192.168.68.109:8000/telemetry/mystique/power
```

### v0.23 ready-when (Apocalypse status)

```bash
B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
curl -sS $B/health                                   # {"status":"ok"}
curl -sS -H "$H" $B/telemetry/apocalypse/status      # Jetson up → {"status":"online"}
curl -sS -i $B/telemetry/apocalypse/status           # 401 without token
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" \
  -v -t qe/apocalypse/status -C 1 -W 5               # qe/apocalypse/status online
# On the Jetson: sudo systemctl stop apocalypse-status  (clean offline)
#   — or pull power (LWT offline after broker keepalive, ~90 s)
curl -sS -H "$H" $B/telemetry/apocalypse/status      # {"status":"offline"}
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" \
  -v -t qe/apocalypse/status -C 1 -W 5               # qe/apocalypse/status offline
# Start Apocalypse again → online. Then restart the API and confirm retained repopulates:
sudo systemctl restart magneto-api && sleep 5
curl -sS -H "$H" $B/telemetry/apocalypse/status
# Regression — existing routes still OK:
for p in sabretooth/status sabretooth/dht sabretooth/sentinel/door sabretooth/sentinel/manual \
         sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v mystique/power; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

### v0.26 ready-when (Mystique V / A / Hz / kWh)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
curl -sS -H "$H" $B/telemetry/mystique/voltage;   echo
curl -sS -H "$H" $B/telemetry/mystique/current;   echo
curl -sS -H "$H" $B/telemetry/mystique/frequency; echo
curl -sS -H "$H" $B/telemetry/mystique/energy;    echo
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" -v -t qe/asteroid-m/mystique/voltage_v    -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" -v -t qe/asteroid-m/mystique/current_a    -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" -v -t qe/asteroid-m/mystique/frequency_hz -C 1 -W 5
mosquitto_sub -h 192.168.68.109 -u "$MQTT_USER" -P "$MQTT_PASSWORD" -v -t qe/asteroid-m/mystique/energy_wh    -C 1 -W 5
curl -sS -i $B/telemetry/mystique/voltage                               # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/mystique/voltage   # 401 wrong token
# Regression — existing routes unchanged:
curl -sS $B/health; echo
for p in mystique/power sabretooth/status sabretooth/dht sabretooth/sentinel/door \
         sabretooth/sentinel/manual sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

- Each route value equals its MQTT leaf (readings refresh ~10 s, so allow one update between commands).
- `energy_wh` equals the MQTT payload; `energy_kwh` equals `energy_wh / 1000` rounded to 3 decimals.

### v0.29 ready-when (Sentinel d1–d4)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
for n in d1 d2 d3 d4; do
  curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo
  mosquitto_sub -h 192.168.68.109 -p 1883 -t "qe/asteroid-m/sabretooth/sentinel/$n" -C 1 -v
done
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
# Optional: flip one of D1–D4 on the panel and re-run both (Sentinel polls ~1 s).
curl -sS -i $B/telemetry/sabretooth/sentinel/d1                                # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/sabretooth/sentinel/d1   # 401 wrong token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'   # 0.29.0
# Regression — existing routes unchanged:
curl -sS $B/health; echo                                                       # {"status":"ok"}
for p in sabretooth/sentinel/door sabretooth/sentinel/manual sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v \
         sabretooth/status sabretooth/dht mystique/power mystique/voltage mystique/current mystique/frequency \
         mystique/energy apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

- Each `dN` route value equals the MQTT payload for `qe/asteroid-m/sabretooth/sentinel/dN`.
- `/health` stays `{"status":"ok"}` (no version field); the version is read from `/openapi.json`.

### v0.32 ready-when (Sentinel d5 / d6 / d7 / kb)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
for n in d5 d6 d7 kb; do
  curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo
  mosquitto_sub -h 192.168.68.109 -p 1883 -t "qe/asteroid-m/sabretooth/sentinel/$n" -C 1 -v
done
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
# Optional: flip D5 / D6 / D7 / KB on the panel (P05 / P06 / P07 / P04) and re-run both within ~1 s.
curl -sS -i $B/telemetry/sabretooth/sentinel/kb                                   # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/sabretooth/sentinel/kb  # 401 wrong token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'   # 0.32.0
# Regression — /health plus all 16 existing telemetry routes unchanged:
curl -sS $B/health; echo                                                          # {"status":"ok"}
for p in mystique/power mystique/voltage mystique/current mystique/frequency mystique/energy \
         sabretooth/status sabretooth/dht \
         sabretooth/sentinel/door sabretooth/sentinel/manual sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v \
         sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 \
         apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

- Each new route value equals the MQTT payload for its topic.
- `/health` stays `{"status":"ok"}` (no version field); the version is read from `/openapi.json`.

### v0.35 ready-when (Sentinel d8 / d9)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
# on Magneto (192.168.68.109)
cd /opt/magneto-api && git pull
.venv/bin/pip install -r requirements.txt   # no dependency change; harmless
sudo systemctl restart magneto-api && systemctl status magneto-api --no-pager

B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
for n in d8 d9; do
  curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo
  mosquitto_sub -h 192.168.68.109 -p 1883 -v -t "qe/asteroid-m/sabretooth/sentinel/$n" -C 1
done
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
# Optional: flip D8 (P17) / D9 (P16) on the panel and re-run both within ~1 s.
curl -sS -i $B/telemetry/sabretooth/sentinel/d8                                   # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/sabretooth/sentinel/d9  # 401 wrong token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.35.0 23 22
# Regression:
curl -sS $B/health; echo                                                          # {"status":"ok"}
for p in sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 \
         sabretooth/sentinel/d5 sabretooth/sentinel/d6 sabretooth/sentinel/d7 sabretooth/sentinel/kb \
         mystique/power apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

- Each d8 / d9 route value equals the MQTT payload for its topic.
- The openapi line prints `0.35.0 23 22` (version, paths incl. `/health`, telemetry routes).
- `/health` stays `{"status":"ok"}` (no version field); the version is read from `/openapi.json`.

### v0.54 ready-when (MQTT link-down) — Pi prove, relay method

Helder deploys and proves on the Pi (bots do not restart, install or apply anything there). The prove cuts **only the API's** MQTT link: Mosquitto and Home Assistant are never stopped or reconfigured. Method: point just `magneto-api` at a tiny stdlib TCP relay on `127.0.0.1:18830` (a runtime systemd drop-in in `/run` sets only `MQTT_HOST` / `MQTT_PORT`), then Ctrl-C the relay = link cut, run it again = link back. `/etc/magneto-api.env` is never edited or copied, and `/run` is a tmpfs, so a reboot also clears the drop-in.

Why not the alternatives: an iptables `-m owner --uid-owner` rule was **rejected** because the unit runs as `User=homeassistant` (`deploy/magneto-api.service`), the account a Home Assistant Core install normally runs as, so it would very likely cut HA's MQTT link too. An iptables `-m cgroup` rule would be scoped correctly but is a root firewall change on the MicroK8s master, depends on iptables/nft + `xt_cgroup`, and only notices the cut on the next outgoing packet. `ss -K` only tests the blip path. `IPAddressDeny=` needs a restart, which empties the cache (tests the `503` path, not this).

Timings: cut → API `504` after ~15 s → clients show it at their next auto-refresh (≤ ~27 s after the cut, no F5 / Refresh). Restore → API `200` ≤ ~4 s → covered routes `200` after the next live publish (≤ ~10 s) → clients fully back ≤ ~26 s.

```bash
# 0. Deploy v0.54, then read-only pre-checks — on Magneto (192.168.68.109)
cd /opt/magneto-api && git pull
.venv/bin/pip install -r requirements.txt   # no dependency change; harmless
sudo systemctl restart magneto-api && systemctl status magneto-api --no-pager
systemctl show magneto-api -p User                      # User=homeassistant
sudo grep -E '^MQTT_(HOST|PORT)=' /etc/magneto-api.env   # relay upstream; if absent: 127.0.0.1 and 1883
ss -ltn 'sport = :18830'                                 # header only = port free
B=http://192.168.68.109:8000
MAGNETO_API_TOKEN=…   # same value as in /etc/magneto-api.env; never commit
H="Authorization: Bearer $MAGNETO_API_TOKEN"
curl -sS $B/health; echo                                 # {"status":"ok","mqtt":"up","mqtt_down_for_s":null}
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.54.0 33 32
curl -sS -o /dev/null -w '%{http_code}\n' $B/telemetry/sabretooth/status   # 401 without token

# 1. Relay script (stdlib only; the exact file proven on the box)
cat > /tmp/mqtt-cut-proxy.py <<'PYEOF'
#!/usr/bin/env python3
"""magneto-api v0.54 prove helper (stdlib only). Relays 127.0.0.1:LISTEN -> UPSTREAM_HOST:UPSTREAM_PORT.
Ctrl-C (or kill) exits at once and the kernel closes every relayed socket: the API's MQTT link is cut.
Run it again to restore the link. Usage: python3 mqtt-cut-proxy.py 18830 127.0.0.1 1883"""
import asyncio, os, signal, sys

LISTEN, UP_HOST, UP_PORT = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])

async def pipe(r, w):
    try:
        while data := await r.read(65536):
            w.write(data)
            await w.drain()
    except ConnectionError:
        pass
    finally:
        w.close()

async def handle(cr, cw):
    try:
        ur, uw = await asyncio.open_connection(UP_HOST, UP_PORT)
    except OSError as e:
        print(f"upstream {UP_HOST}:{UP_PORT} failed: {e}", flush=True)
        cw.close()
        return
    print(f"relay open from {cw.get_extra_info('peername')}", flush=True)
    await asyncio.gather(pipe(cr, uw), pipe(ur, cw))
    print("relay closed", flush=True)

def cut(*_):
    print("cut: exiting, all relayed sockets close now", flush=True)
    os._exit(0)

async def main():
    loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(s, cut)
    srv = await asyncio.start_server(handle, "127.0.0.1", LISTEN)
    print(f"listening 127.0.0.1:{LISTEN} -> {UP_HOST}:{UP_PORT} (Ctrl-C = cut)", flush=True)
    await srv.serve_forever()

asyncio.run(main())
PYEOF

# 2. Terminal 1 (Helder's own user, no sudo; leave it running). Upstream = the values from step 0.
python3 /tmp/mqtt-cut-proxy.py 18830 127.0.0.1 1883
#    → "listening 127.0.0.1:18830 -> 127.0.0.1:1883 (Ctrl-C = cut)"

# 3. Terminal 2: point ONLY magneto-api at the relay (runtime drop-in in /run; the env file is untouched;
#    MQTT_USER / MQTT_PASSWORD still come from /etc/magneto-api.env and pass through the relay)
sudo mkdir -p /run/systemd/system/magneto-api.service.d
printf '[Service]\nEnvironmentFile=/run/magneto-api-v054-prove.env\n' | sudo tee /run/systemd/system/magneto-api.service.d/v054-prove.conf
printf 'MQTT_HOST=127.0.0.1\nMQTT_PORT=18830\n' | sudo tee /run/magneto-api-v054-prove.env
sudo systemctl daemon-reload && sudo systemctl restart magneto-api
systemctl show magneto-api -p DropInPaths                # lists /run/systemd/system/magneto-api.service.d/v054-prove.conf
journalctl -u magneto-api -n 20 --no-pager | grep -E 'MQTT connecting|MQTT link up'   # 127.0.0.1:18830 … link up (49 topics subscribed; 33 before v1.27)
#    Terminal 1 prints "relay open from ('127.0.0.1', …)". Wait ~30 s: the covered routes pass the v0.50
#    "retained value, age unknown" phase (≤ ~10 s); then all 32 telemetry routes are 200:
for p in mystique/power mystique/voltage mystique/current mystique/frequency mystique/energy sabretooth/dht \
         sabretooth/status apocalypse/status \
         sabretooth/sentinel/door sabretooth/sentinel/manual sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v \
         sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 sabretooth/sentinel/d5 \
         sabretooth/sentinel/d6 sabretooth/sentinel/d7 sabretooth/sentinel/d8 sabretooth/sentinel/d9 sabretooth/sentinel/kb \
         sabretooth/sentinel/k1 sabretooth/sentinel/k2 sabretooth/sentinel/k3 sabretooth/sentinel/k4 sabretooth/sentinel/k5 \
         sabretooth/sentinel/k6 sabretooth/sentinel/k7 sabretooth/sentinel/k8 sabretooth/sentinel/k9 sabretooth/sentinel/id1; do
  curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/$p; done

# 4. Blip prove (no false alarm): in terminal 1 press Ctrl-C, then IMMEDIATELY re-run the step 2 command
#    (up-arrow + Enter, ≤ 2 s). Meanwhile in terminal 2:
for i in $(seq 1 20); do printf '%s ' "$(date +%T)"; curl -sS -w ' %{http_code} ' -H "$H" $B/telemetry/sabretooth/status; curl -sS $B/health; echo; sleep 1; done
#    → every status line 200 {"status":"online"} (no "mqtt link down" 504 at all); /health may show
#      "mqtt":"down","mqtt_down_for_s" ≤ ~5 for a few seconds, then "up". Web / desktop (no clicks): no change.

# 5. Long cut: in terminal 1 press Ctrl-C and do NOT restart it. In terminal 2 (~40 s):
for i in $(seq 1 20); do printf '%s ' "$(date +%T)"; curl -sS -w ' %{http_code} ' -H "$H" $B/telemetry/sabretooth/status; curl -sS $B/health; echo; sleep 2; done
#    → 200 for ~15 s, then 504 {"detail":"sabretooth status stale: mqtt link down 16 s (grace 15 s)"};
#      /health stays 200 {"status":"ok","mqtt":"down","mqtt_down_for_s":N} with N growing;
#      journal: "MQTT error: [Errno 111] Connection refused; retry in 3s" every ~3 s.
curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/mystique/power        # 504 power_w stale: mqtt link down N s (grace 15 s)
curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/sabretooth/sentinel/door   # 504 sentinel door stale: mqtt link down N s (grace 15 s)
curl -sS -o /dev/null -w '%{http_code}\n' $B/telemetry/sabretooth/status      # still 401 without token
#    Web + desktop WITHOUT pressing F5 / Refresh, ≤ ~27 s after the Ctrl-C: the 6 Mystique / DHT cards amber
#      "<leaf> stale: mqtt link down N s (grace 15 s)"; the other 26 cards red "<x> HTTP 504" (desktop: status /
#      door / manual / auto / cmd-230v add "Gateway Timeout"); the FastAPI /health card unchanged green "ok".
#    Home Assistant is unaffected (its own connection is direct): its MQTT entities keep updating, e.g.
mosquitto_sub -h 192.168.68.109 -t qe/asteroid-m/mystique/power_w -C 2 -W 25
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)

# 6. Restore: in terminal 1 re-run the step 2 command
#    → ≤ ~4 s: journal "MQTT link up (49 topics subscribed)", /health "mqtt":"up","mqtt_down_for_s":null;
#      status / Sentinel / Apocalypse 200 at once (retained redelivery); the 6 covered routes 504
#      "<leaf> stale: last update N s ago (ttl 30 s)" until the next live publish (≤ ~10 s), then 200.
#      Clients: everything back at the next auto-refresh (≤ 12 s later), no clicks.

# 7. Cleanup (in this order: API back on the direct broker first, then stop the relay)
sudo rm /run/systemd/system/magneto-api.service.d/v054-prove.conf /run/magneto-api-v054-prove.env
sudo rmdir /run/systemd/system/magneto-api.service.d
sudo systemctl daemon-reload && sudo systemctl restart magneto-api
#    then press Ctrl-C in terminal 1 (nothing is connected through it any more) and:
rm /tmp/mqtt-cut-proxy.py
systemctl show magneto-api -p DropInPaths                # no v054-prove.conf
ss -tn 'dport = :18830'                                  # header only
journalctl -u magneto-api -n 20 --no-pager | grep -E 'MQTT connecting|MQTT link up'   # back on the original host:port
curl -sS $B/health; echo                                 # {"status":"ok","mqtt":"up","mqtt_down_for_s":null}
journalctl -u magneto-api -n 50 --no-pager               # no tracebacks
unset MAGNETO_API_TOKEN H B
```

- Step 0: openapi prints `0.54.0 33 32`; `/health` shows `mqtt` `up`.
- Step 3: the journal shows the API connecting to `127.0.0.1:18830`; all 32 routes `200` after ≤ ~10 s.
- Step 4: zero `504` "mqtt link down" lines during the blip.
- Step 5: `504` with the exact detail on all 32 routes after ~15 s; `/health` `200` `down`; HA keeps updating.
- Step 6: back to `200` without clicks; covered routes after ≤ ~10 s more.
- Step 7: drop-in gone, API on the original broker address, `mqtt` `up`. If anything is left behind, a reboot also clears the `/run` drop-in (the API then connects directly again). If the relay is stopped while the drop-in is still in place, every route reports link-down (`504`) — visible and honest; remove the drop-in or reboot.

**Rollback:** add `MAGNETO_LINK_GRACE_S=0` to `/etc/magneto-api.env` and `sudo systemctl restart magneto-api` — exact v0.50 responses on all 33 routes, `/health` included. Full rollback: `git revert` the v0.54 merge, `git pull` on the Pi, restart.

**Paper open questions (Helder ACCEPTed the paper; implemented as recommended):**

1. Grace default 15 s vs 10 s / 30 s → **15 s** (≈ 4–5 reconnect attempts, covers a Mosquitto restart, half the 30 s TTL, outage visible in ~27 s with the 12 s client refresh).
2. `/health`: additive `mqtt` / `mqtt_down_for_s` with `status` kept `"ok"`, vs unchanged, vs `status: "degraded"` (both clients would show it green) → **additive fields, status `"ok"`** (both health cards proven byte-identical).
3. Pi prove method: stdlib relay via a `/run` drop-in, vs an iptables cgroup rule → **relay** (no firewall change on the MicroK8s host, HA / Mosquitto untouched, reboot-safe, box-proven).

### v0.50 ready-when (staleness TTL)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
# on Magneto (192.168.68.109)
cd /opt/magneto-api && git pull
.venv/bin/pip install -r requirements.txt   # no dependency change; harmless
sudo systemctl restart magneto-api && systemctl status magneto-api --no-pager

B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
# 1. Right after the restart: covered routes may be 504 "retained value, age unknown" for ≤ ~10 s, then 200
for i in $(seq 1 10); do curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/mystique/power; sleep 2; done
# 2. All 33: the 6 covered → 200; the 26 exempt + /health unchanged
curl -sS $B/health; echo                                                           # {"status":"ok"}
for p in mystique/power mystique/voltage mystique/current mystique/frequency mystique/energy sabretooth/dht \
         sabretooth/status apocalypse/status \
         sabretooth/sentinel/door sabretooth/sentinel/manual sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v \
         sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 sabretooth/sentinel/d5 \
         sabretooth/sentinel/d6 sabretooth/sentinel/d7 sabretooth/sentinel/d8 sabretooth/sentinel/d9 sabretooth/sentinel/kb \
         sabretooth/sentinel/k1 sabretooth/sentinel/k2 sabretooth/sentinel/k3 sabretooth/sentinel/k4 sabretooth/sentinel/k5 \
         sabretooth/sentinel/k6 sabretooth/sentinel/k7 sabretooth/sentinel/k8 sabretooth/sentinel/k9 sabretooth/sentinel/id1; do
  curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/$p; done
curl -sS -o /dev/null -w '%{http_code}\n' $B/telemetry/mystique/power             # 401 without token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.50.0 33 32
# 3. Retain flag on the Pi's Mosquitto (read-only): first line "1 <value>" (retained), next live line "0 <value>"
mosquitto_sub -h 192.168.68.109 -p 1883 -t qe/asteroid-m/mystique/power_w -F '%r %p' -C 2
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
# 4. Observe stale without touching firmware / hardware: TTL shorter than the 10 s cadence, then remove it
echo 'MAGNETO_STALE_TTL_S=5' | sudo tee -a /etc/magneto-api.env && sudo systemctl restart magneto-api
for i in $(seq 1 10); do curl -sS -w ' %{http_code}\n' -H "$H" $B/telemetry/mystique/power; sleep 2; done
#    → roughly half the lines are 504 {"detail":"power_w stale: last update 6 s ago (ttl 5 s)"}
#    optional: reload the web page / press Refresh on desktop in this window → red "power HTTP 504" / "power HTTP 504 Gateway Timeout"
sudo sed -i '/^MAGNETO_STALE_TTL_S=5$/d' /etc/magneto-api.env && sudo systemctl restart magneto-api   # back to default 30
journalctl -u magneto-api -n 50 --no-pager                                         # no tracebacks
```

- Step 1: at most ~10 s of `504` "age unknown", then `200` on every covered route.
- Step 2: 6 covered `200`; Sentinel × 24, both status routes and `/health` exactly as before; `401` without token; openapi prints `0.50.0 33 32`.
- Step 3: if `mosquitto_sub -F %r` is not supported by the Pi's Mosquitto, skip it; steps 1 and 4 still show the behaviour.
- **Optional, only if Helder chooses:** power off Mystique ≥ 40 s → the 5 Mystique routes go `504` "last update N s ago (ttl 30 s)" and recover ≤ ~10 s after power-on; or power off Sabretooth → DHT `504` after 30 s, status `offline` after ~45 s (LWT), Sentinel keeps the last value (exempt).
- Do **not** stop Mosquitto to test this (it also takes down HA).

### v0.41 ready-when (Sentinel k5 / k6 / k7 / k8 / k9 / id1)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
# on Magneto (192.168.68.109)
cd /opt/magneto-api && git pull
.venv/bin/pip install -r requirements.txt   # no dependency change; harmless
sudo systemctl restart magneto-api && systemctl status magneto-api --no-pager

B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
for n in k5 k6 k7 k8 k9 id1; do
  curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo
  mosquitto_sub -h 192.168.68.109 -p 1883 -v -t "qe/asteroid-m/sabretooth/sentinel/$n" -C 1
done
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
curl -sS -i $B/telemetry/sabretooth/sentinel/k5                                    # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/sabretooth/sentinel/id1  # 401 wrong token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.41.0 33 32
journalctl -u magneto-api -n 50 --no-pager | grep 'topics='                        # 33 topics listed
# Regression:
curl -sS $B/health; echo                                                           # {"status":"ok"}
for p in sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 \
         sabretooth/sentinel/d5 sabretooth/sentinel/d6 sabretooth/sentinel/d7 sabretooth/sentinel/d8 \
         sabretooth/sentinel/d9 sabretooth/sentinel/kb sabretooth/sentinel/k1 sabretooth/sentinel/k2 \
         sabretooth/sentinel/k3 sabretooth/sentinel/k4 sabretooth/sentinel/door sabretooth/sentinel/manual \
         sabretooth/sentinel/auto sabretooth/sentinel/cmd-230v mystique/power apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

**Required — ID1 (P25) flip** (covers the case where the 21 Sep walk did not exercise P25):

```bash
curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/id1; echo                        # note the value
# assert / release ID1 on the panel (chip B 0x21 silk P25 = B7), wait ~1 s, then:
curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/id1; echo                        # value flipped
mosquitto_sub -h 192.168.68.109 -p 1883 -v -t 'qe/asteroid-m/sabretooth/sentinel/id1' -C 1   # same value
for n in k5 k6 k7 k8 k9; do curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo; done # unchanged
```

**Optional — one-at-a-time flips of the other five** (remap re-check): assert K5 (P11), K6 (P10), K7 (P18), K8 (P19), K9 (P20) in turn and re-run the loop within ~1 s — only that leaf flips.

- Each route value equals the MQTT payload for its topic.
- The ID1 (P25) flip changes `id1` (route and `mosquitto_sub` agree) and nothing else. This step is required; v0.41 is not proven without it.
- The openapi line prints `0.41.0 33 32` (version, paths incl. `/health`, telemetry routes); the journal lists 33 topics.
- `/health` stays `{"status":"ok"}` (no version field); the 26 existing telemetry routes are unchanged.

### v0.38 ready-when (Sentinel k1 / k2 / k3 / k4)

Helder deploys and proves on the Pi (bots do not restart or install anything there):

```bash
# on Magneto (192.168.68.109)
cd /opt/magneto-api && git pull
.venv/bin/pip install -r requirements.txt   # no dependency change; harmless
sudo systemctl restart magneto-api && systemctl status magneto-api --no-pager

B=http://192.168.68.109:8000; H="Authorization: Bearer $MAGNETO_API_TOKEN"
for n in k1 k2 k3 k4; do
  curl -sS -H "$H" $B/telemetry/sabretooth/sentinel/$n; echo
  mosquitto_sub -h 192.168.68.109 -p 1883 -v -t "qe/asteroid-m/sabretooth/sentinel/$n" -C 1
done
# If the broker requires auth, add: -u "$MQTT_USER" -P "$MQTT_PASSWORD"  (values from /etc/magneto-api.env; never commit)
# One-at-a-time K flip check (remap re-check): assert each K input on the panel in turn
# (K1 = P15, K2 = P14, K3 = P13, K4 = P12) and re-run the loop within ~1 s — only that leaf flips.
curl -sS -i $B/telemetry/sabretooth/sentinel/k1                                  # 401 without token
curl -sS -i -H "Authorization: Bearer wrong" $B/telemetry/sabretooth/sentinel/k4 # 401 wrong token
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.38.0 27 26
# Regression:
curl -sS $B/health; echo                                                          # {"status":"ok"}
for p in sabretooth/sentinel/d1 sabretooth/sentinel/d2 sabretooth/sentinel/d3 sabretooth/sentinel/d4 \
         sabretooth/sentinel/d5 sabretooth/sentinel/d6 sabretooth/sentinel/d7 sabretooth/sentinel/d8 \
         sabretooth/sentinel/d9 sabretooth/sentinel/kb mystique/power apocalypse/status; do
  curl -sS -H "$H" $B/telemetry/$p; echo; done
```

- Each kN route value equals the MQTT payload for its topic; the one-at-a-time flip changes only that leaf.
- The openapi line prints `0.38.0 27 26` (version, paths incl. `/health`, telemetry routes).
- `/health` stays `{"status":"ok"}` (no version field); the version is read from `/openapi.json`.

## Out of scope (v0.54)

Web / desktop changes (e.g. showing the link detail on non-covered cards, new subtitles), contract / MQTT / HA / firmware / Mosquitto config changes, new topics, changing the aiomqtt keepalive, MQTT 5 expiry, clearing the cache on link-down, per-route grace values, `deploy/` changes, `pyproject.toml`, tests folder, bot restart / install / apply on the Pi.

## Out of scope (v0.50)

Web / desktop changes (e.g. a dedicated "stale" text), contract / MQTT / firmware / HA changes, new MQTT topics or heartbeats, MQTT 5 message expiry, TTL or derived staleness for Sentinel and status leaves, flagging routes while the API's own MQTT link is down, subscribing to `qe/asteroid-m/mystique/status`, `/health` changes, per-group TTL env vars, tests folder, `pyproject.toml`, NaN/inf guard, bot restart / install on Pi.

## Out of scope (v0.41)

K-contactors, OpenClaw, web / desktop cards for k5–k9 / id1 (later slices), physical meaning of K5–K9 / ID1, staleness TTL, `/health` version field, `pyproject.toml`, HA, firmware, contract changes, new MQTT topics or renames, writes / `/set`, tests folder, bot restart / install on Pi.

## Out of scope (v0.38)

Other Sentinel leaves (k5–k9, id1; served from v0.41), K-contactors, OpenClaw, web / desktop cards for k1–k4 (later slices), physical meaning of K1–K4, staleness TTL, `/health` version field, `pyproject.toml`, HA, firmware, contract changes, new MQTT topics or renames, writes / `/set`, tests folder, bot restart / install on Pi.

## Out of scope (v0.35)

Other Sentinel leaves (k5–k9, id1; k1–k4 served from v0.38, k5–k9 / id1 from v0.41), K-contactors, OpenClaw, web / desktop cards for d8 / d9 (later slices), staleness TTL, `/health` version field, `pyproject.toml`, HA, firmware, contract changes, new MQTT topics or renames, writes / `/set`, tests folder, bot restart / install on Pi.

## Out of scope (v0.32)

Other Sentinel leaves (k5–k9, id1; k1–k4 served from v0.38, k5–k9 / id1 from v0.41; d8/d9 bench-proven by Helder 21 Sep 2026 on live16 (sabretooth#11 ac73420, #12 9d4cfe3); served from v0.35), web / desktop cards for d5–d7 / kb (later slices), staleness TTL, `/health` version field, `pyproject.toml`, HA, firmware, contract changes, new MQTT topics or renames, writes / `/set`, tests folder, bot restart / install on Pi.

## Out of scope (v0.29)

Other Sentinel leaves (d5–d9, kb, k1–k9, id1 — all since served, k5–k9 / id1 from v0.41), staleness TTL, `/health` version field, web / desktop, HA, firmware, contract changes, new MQTT topics, writes / `/set`, tests folder, bot restart / install on Pi.

## Out of scope (v0.26)

Web / desktop, new MQTT topics, writes / commands, HA changes, Mystique firmware, NaN/inf guard, bot restart / install on Pi.

## Out of scope (v0.23)

Web / desktop (Next/Tauri UI), new MQTT topics (no other `qe/apocalypse/` leaves), any Apocalypse publisher change, writes / commands / `/set`, OpenClaw / Frigate / Ollama, kubectl / helm, bot apply on Pi.

## Out of scope (v0.19)

Other Sentinel leaves (d1–d9, kb, k1–k9, id1 — all since served, k5–k9 / id1 from v0.41), HA YAML, firmware, Next/Tauri UI, desktop, Apocalypse, new MQTT topics, `/set`, kubectl, bot apply on Pi.

## v1.10 — `GET /telemetry/sabretooth/sentinel/snapshot` (0.103.0)

One read-only, lock-consistent snapshot of Sabretooth status plus all 24 Sentinel leaves, so a later client slice can replace the 25 Sabretooth requests of every 12 s render with one. Same bearer token as every leaf (401 without or with a wrong token); always 200 when authorized.

```json
{"status": "online", "status_link_down": false,
 "leaves": {"door": "CLOSED", "manual": "ON", "auto": "OFF", "cmd-230v": "OFF",
            "d1": "OFF", "…": "…", "d9": "OFF", "kb": "OFF", "k1": "ON", "…": "…", "k9": "OFF", "id1": "OFF"},
 "link_down": [], "mqtt_down_for_s": null, "as_of_t": 1792200000.4}
```

- Keys are the route segments, in route order (`cmd-230v`, not the single route's body key `cmd_230v`).
- Per leaf, the same envelope as v1.06 `/inputs`: never seen → `null`, not in `link_down` (route 503); seen while the MQTT link is down past the grace → `null` and listed in `link_down` (route 504); else the value. Never-seen beats link-down.
- No new topics, no publish, no new dependencies. Every existing GET body is byte-identical to e2adf60 (`tests/fixtures/v110_existing_golden.json`); `/openapi.json` differs only by the new path and `info.version`.
- Tests: `tests/test_sentinel_snapshot.py`.

## v1.13 — `GET /telemetry/mystique/snapshot` (0.104.0)

One read-only, lock-consistent snapshot of Mystique's five leaves (power_w, voltage_v, current_a, frequency_hz, energy_wh) plus `energy_kwh`, so a later client slice can replace five GETs with one. Same bearer token as every leaf (401 without or with a wrong token); always 200 when authorized. Mystique only (no Sabretooth DHT).

```json
{"leaves": {"power_w": 2410.0, "voltage_v": 231.4, "current_a": 10.1, "frequency_hz": 50.01,
            "energy_wh": 1234567.0, "energy_kwh": 1234.567},
 "stale": {}, "link_down": [], "mqtt_down_for_s": null, "as_of_t": 1792220000.0}
```

- Per leaf, the single route's outcome at the same instant (order 503 → link 504 → TTL 504): never seen → `null` (route 503; never-seen beats link-down); MQTT link down past the grace → `null` and listed in `link_down`; not live-fresh (TTL, retained-only, restored) → `null` and `stale[leaf]` = the route's exact 504 detail (e.g. `"power_w stale: last update 20 s ago (ttl 12 s)"`). `energy_kwh` is `null` whenever `energy_wh` is.
- The TTL and link rules now live in `mqtt_cache.fresh_detail` / `link_detail`, shared by the single routes and the snapshot; single-route bodies are unchanged.
- No new topics, no publish, no new dependencies. Every existing GET (48) is byte-identical to 6138bbe (`tests/fixtures/v113_existing_golden.json`); `/openapi.json` differs only by the new path and `info.version`. `pyproject.toml` stays 0.11.0.
- Tests: `tests/test_mystique_snapshot.py`.

## v1.19 — `GET /telemetry/mystique/energy/snapshot` (0.105.0)

One read-only, lock-consistent read of the three `energy_wh`-gated energy routes. `energy_wh` is read **once** and gated once in the single routes' order (never seen → link → TTL / restored / retained); then the existing builders run on that same value. `days` query: default 7, 1–31 (422 outside), as `/energy/days`.

- Reply (always 200 with the token): `parts` (`today`, `hours`, `days` = each route's 200 body or `null`), `unavailable` (part → the route's exact 503 detail), `stale` (part → the route's exact TTL 504 detail), `link_down` (parts behind the route's link 504), `mqtt_down_for_s`, `days`, `as_of_t`.
- Same bearer token: 401 without / wrong. GET only. No new topic, no publish, no state; the builders are unchanged.
- Tests: `tests/test_energy_snapshot.py` (per-part parity with the single routes over 12 scenes, atomicity, auth / 422 / 405, every existing GET byte-identical to main 6737dbf via `tests/fixtures/v119_existing_golden.json`, OpenAPI differs only by the new path and version).

## v1.27 — `GET /telemetry/sabretooth/relays` (0.107.0)

R1: read-only relay state and name map. Paper `/workspace/v127-relay-state/paper.md` (Helder ACCEPT with defaults, plus Benje's `from_retained`).

**Subscriptions.** The worker now subscribes to 16 more **exact** topics, `qe/asteroid-m/sabretooth/relay/00/state` … `/15/state` (existing retained leaves, `ON` | `OFF`, QoS 1; asteroid-m contracts/mqtt.md:15-20). That makes 33 + 16 = **49**.
- It is still `SubscribeOnlyClient`: no wildcard, no publish, no Will.
- No command topic, no ACL change (the API already has `read qe/asteroid-m/#`), no new topics, no new deps.

**Ingest.**
- Exactly `ON` or `OFF` is accepted, after the usual strip.
- Anything else keeps the old value and counts in `GET /telemetry/mystique/ingest` → `relay_state_rejects` (`"00"` … `"15"`, zeros when unseen).

**Route.** `GET /telemetry/sabretooth/relays` uses the bearer token (401 without) and always returns 200 when authorized:
`{status, status_link_down, echo_only_arming_unconfirmed: true, relays: [16 × {id, name, state, last_seen_t, from_retained, stale}]}`.
- **Names (fixed, in code):** `00` KB, `01`-`09` K1-K9, `10`-`15` Reserva 1-6.
- **`state`:** `ON` | `OFF` | `unknown` (never seen).
- **`last_seen_t`:** receipt epoch seconds, also on retained replay, or `null`.
- **`from_retained`:** `true` when the last accepted state came from a retained message; a later live publish flips it to `false`.
- **`stale`:** `true` when any of these holds:
  - status is not `online` (LWT `offline`, or unknown);
  - the link has been down past the grace;
  - the relay has not been seen since the last (re)connect (unverified).

  A stale relay keeps its last value.
- **`echo_only_arming_unconfirmed` is always `true`.** The API cannot see serial (`LIVE relays 00-15 armed`), and an unarmed live16 board echoes `state` in dry-run.

**Verify (Nadinho, Magneto):**
- `journalctl -u magneto-api -n 20 --no-pager | grep 'MQTT link up'` shows `49 topics subscribed`.
- `curl -sS -H "Authorization: Bearer $MAGNETO_API_TOKEN" $B/telemetry/sabretooth/relays` returns 16 entries.
- `curl -sS -H "Authorization: Bearer $MAGNETO_API_TOKEN" $B/telemetry/mystique/ingest` has `relay_state_rejects` all 0.

## v1.30 — box selector mode on `GET /telemetry/sabretooth/relays` (0.108.0)

R2, API read-only first. Paper `/workspace/v130-relay-mode-api/paper.md` (Helder ACCEPT with defaults; reviewed by Teca and Daniel).

**Change.** The relays body gains fields; nothing is removed. The v1.27 fields stay byte-compatible: `tests/fixtures/v127_relays_golden.json` was recorded on main `05af175`.
- Top level: `box_mode: {mode, manual, auto, stale}`, placed before `relays`.
  - `mode` is `manual` | `auto` | `invalid` | `unknown`.
  - `manual` and `auto` are the last cached `ON` | `OFF` | `null`.
- Each relay gains `mode: "unknown"` and `mode_source: null`. **No per-relay mode source exists.**

**Rules (exact).**
- `unknown`: either leaf (`sentinel/manual`, `sentinel/auto`) has not been seen since the API (re)connected. One leaf never seen is `unknown`, never `invalid`.
- `invalid`: both leaves are fresh and are both `ON` or both `OFF`. The later card shows it as "invalid (both/neither)".
- `manual`: manual `ON` and auto `OFF`. `auto`: auto `ON` and manual `OFF`.
- `stale` is `true` when `sabretooth/status` is `offline` (the LWT) or unknown, when the link has been down past the grace period, or when a leaf hasn't been seen since reconnect. It is never based on age alone, because the leaves are retained.
- Bits are active-LOW on the board, so `ON` means asserted (sabretooth `src/sentinel.cpp:97-98`).

**Load-shed is unchanged.** `loadshed.derive_mode` still maps both-same to `unknown` for its gate. `box_mode()` is display only.

**Read-only.**
- No subscription change: 49 exact topics, and `manual`/`auto` were already subscribed.
- No publish, no Will, no `/set`, no ACL change, no new topics, no new deps.

**Helder (2026-10-18).**
- `manual` is the **panel hand switch that overrides everything**.
- There are **no per-relay physical Manual/Auto switches**, so option (c), a per-relay mode leaf, is **closed for good**.
- Per Daniel, mode is Magneto decision logic and the firmware stays a plain executor. The selector is not proven to gate coils in hardware, so clients must never imply that it blocks or enables a coil.

**Tests:** `tests/test_relays_mode.py`: 15 tests, all on the fake broker on 127.0.0.1.

## v1.43 — `/openapi.json` behind the API bearer token; docs off (0.110.0)

- `GET /openapi.json` now needs `Authorization: Bearer <MAGNETO_API_TOKEN>` (the same `require_bearer_token` as telemetry):
  - no header → `401` `Missing or invalid Authorization header` + `WWW-Authenticate: Bearer`;
  - wrong token → `401` `Invalid token`;
  - token not configured → `500`;
  - right token → `200`, the same schema as before (`app.openapi()`), byte-identical apart from `info.version`. `HEAD` is now `405` (GET only).
- `/docs`, `/redoc` and `/docs/oauth2-redirect` are **off** (`404`, with or without a token): `FastAPI(..., openapi_url=None, docs_url=None, redoc_url=None)`. A browser cannot send the bearer header, and the pages loaded JS from a CDN.
- `/health` is unchanged and still public: `{"status":"ok"}` (+ `mqtt` / `mqtt_down_for_s`), **no version field**. The served version is read from the authed `/openapi.json`.
- Read the version without putting the token in argv or history: send the header as curl config on stdin (`printf` is a shell builtin, so the token never shows in `ps`). The older ready-when lines above use this form too.

```bash
B=http://192.168.68.109:8000
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/openapi.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'   # 0.110.0
curl -sS -o /dev/null -w '%{http_code}\n' $B/openapi.json   # 401
curl -sS -o /dev/null -w '%{http_code}\n' $B/docs           # 404
```

- No new routes besides the hidden schema route (`include_in_schema=False`), no new topics, no publish, no new deps; magneto-web and magneto-desktop never called these paths. `pyproject.toml` stays 0.11.0.
- Pi prove steps (Helder): `[P0]` / `[P1]` / `[P2]` in the v1.43 paper (token read from `/etc/magneto-api.env`, header via `curl -K -` on stdin).
- **Tests:** `tests/test_docs_auth.py` (D1–D9). The 11 existing schema reads send the bearer header. The 4 golden comparisons assert the `docs|` keys are now `[404, "application/json", null]`, with the fixtures untouched.

## v1.44 — `GET /telemetry/sabretooth/link-health` (0.111.0)

Read-only Sabretooth MQTT link health from what magneto-api already receives on `qe/asteroid-m/sabretooth/status` (retained birth `online` + LWT `offline`, QoS 1; contract v0.1 @`3141b0b`). Bearer token like the other telemetry routes; **always 200** when authorized (401 without/with a wrong token, 500 if the token is not configured).

- **Memory only.** Counters start at process start (`counter.boot_t`, the same `_boot_t` as `/telemetry/mystique/ingest`) and reset on restart. Nothing goes into `state.json`.
- **Counted transition:** a live (`retain=0`) payload that is not the first status since the API's last connect and differs from the last known state. **Baseline** (never counted): `retain=1`, or the first status since connect (same rule as the `/events` log). A baseline sets `since` to null.
- **No debounce** (unlike `/events`, which drops a reversal inside 10 s). Use this route, not `/events`, for churn.
- `totals.repeat_online` / `repeat_offline`: a live payload equal to the current state. `repeat_online` depends on Sabretooth firmware publishing a birth on every connect (sabretooth `src/mqtt_status.cpp:98` @`c080afcd`); the contract does not guarantee it. **It is not a reconnect count.**
- `totals.changed_across_api_gap`: +1 when the first status after an API link gap differs from the state before the gap. A **lower bound**: at least 1, possibly 0 if it flapped back.
- `windows["1h"|"24h"]`: transitions and `online_s` / `offline_s` / `unknown_s` (they add up to `window_s`; `unknown_s` covers time before the counter start, before the first status, during API link gaps and after a reconnect until the first status), `api_link_down_s`, `covered_s`, `complete`. `24h.sessions`: complete online sessions (counted `offline->online` to the next counted `online->offline`, no API gap in between) that ended in the window: `complete`, `last_s`, `min_s`, `median_s`, `max_s`.
- `state`: `unknown`/`never_seen` before the first status; `stale`/`api_mqtt_link_down` once the API's own MQTT link has been down for `MAGNETO_LINK_GRACE_S` (at once when it is <= 0); `stale`/`not_seen_since_reconnect` after a reconnect until the first status; otherwise the last known `online`/`offline`. No age TTL.
- Durations use the monotonic clock (immune to NTP jumps); times are shown as epoch `*_t` and ISO in `MAGNETO_TZ`. Bounded memory: one ring of 8192 entries (`ring.cap`, fixed in code); `ring.truncated_24h` marks a 24 h window that lost entries to the cap (`24h.complete: false`); `totals` stay exact.
- **Limits:** a stray `offline` delivered after a newer birth shows Sabretooth offline, and counts a transition, until its next birth. The LWT can arrive up to ~45 s after the loss.
- No new topic, subscription or publish (49 exact topics, `SubscribeOnlyClient`); no Mosquitto, HA or contract change; no new env vars or deps. `pyproject.toml` stays 0.11.0.

```bash
B=http://192.168.68.109:8000
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/telemetry/sabretooth/link-health | python3 -m json.tool
curl -sS -o /dev/null -w '%{http_code}\n' $B/telemetry/sabretooth/link-health   # 401
```

- **Tests:** `tests/test_sabretooth_link.py` (paper §7.1 items 1–20, worker path + fake clocks + fake broker on 127.0.0.1). Version pins 0.110.0 -> 0.111.0 and the four "new paths" sets gain this path; fixtures untouched.

## v1.50 — `GET /telemetry/leaves/age` and `GET /telemetry/sabretooth/dht/stats` (0.112.0)

Read-only, memory-only views of what magneto-api already receives. Bearer token like the other telemetry routes (`require_bearer_token`). No new topic, subscription or publish (49 exact topics, `SubscribeOnlyClient`); no Mosquitto, ACL, HA or contract change; no new env vars or deps. Counters start at process start (`counter.boot_t`, the same `_boot_t` as `/telemetry/sabretooth/link-health`) and reset on restart; nothing goes into `state.json`. `pyproject.toml` stays 0.11.0.

### `GET /telemetry/leaves/age`

Age of the last live payload on each of the 49 subscribed topics, a live count per topic, and a per-device rollup. **Always 200** when authorized; a leaf with no live payload since start has `age_s: null`.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | int | 1 |
| `as_of` / `as_of_t` | str ISO (MAGNETO_TZ) / float epoch | read time |
| `counter.boot_t` / `.start` / `.uptime_s` | float / str / float | API process start; the same value in both new routes and in link-health. `memory_only: true`, `reset_on_restart: true` |
| `api_mqtt.link` / `.down_for_s` / `.grace_s` | "up"\|"down" / float\|null / float | API's own broker session (`link_down_for_s` mqtt_cache.py:424, grace default 15 at :406) |
| `devices.<mystique\|sabretooth\|apocalypse>` | object | `leaves` int, `heard_live` int, `newest_age_s` float\|null, `newest_leaf` str\|null, `oldest_age_s` float\|null (oldest **among those heard**) |
| `leaves[]` (49, TOPICS order) | array | `device` str, `leaf` str (e.g. `power_w`, `dht/temperature`, `relay/04/state`), `topic` str, `live_count` int (valid retain=0 payloads since start), `last_live_at` str\|null, `last_live_at_t` float\|null, `age_s` float\|null (1 decimal) |

### `GET /telemetry/sabretooth/dht/stats`

Sabretooth DHT temperature / humidity over the last 1 h and 24 h from live samples kept in memory (ring of 10 800 per field, pruned at 24 h). 200 once a live DHT sample has arrived since start; **503** `{"detail":"no live dht samples yet"}` before that. `/telemetry/sabretooth/dht` is unchanged.

| Field | Type | Meaning |
|---|---|---|
| `schema_version`, `as_of`, `as_of_t`, `counter`, `api_mqtt` | as in A | |
| `last.temperature_c` / `.humidity_pct` | float\|null | last live values |
| `last.last_live_at` / `_t` / `.age_s` | str / float / float | last live DHT sample |
| `windows.1h` / `windows.24h` | object | `window_s` int; `covered_s` float (time since start, capped at the window); `complete` bool (covered ≥ window **and** no ring truncation inside it); `max_gap_s` float\|null (largest gap between consecutive live temperature samples) |
| `windows.*.temperature_c` / `.humidity_pct` | object | `samples` int, `min`/`max` float\|null, `min_at`/`max_at` str\|null (first time it was reached), `mean` float\|null (1 decimal), `last` float\|null |
| `ring.cap` / `.kept_temperature_c` / `.kept_humidity_pct` / `.truncated_24h` | int / int / int / bool | 10 800 per field. Pruned at 24 h. Truncation sets `complete:false` |

### Errors (both routes)

| Code | When | Body / header |
|---|---|---|
| 401 | missing / non-Bearer header | `{"detail":"Missing or invalid Authorization header"}` + `WWW-Authenticate: Bearer` (auth.py:16-21) |
| 401 | wrong token | `{"detail":"Invalid token"}` + `WWW-Authenticate: Bearer` (auth.py:22-28) |
| 500 | `MAGNETO_API_TOKEN` not configured | `{"detail":"MAGNETO_API_TOKEN is not configured"}` (auth.py:10-15) |
| 405 | POST/PUT/DELETE | FastAPI default |
| 503 | **dht/stats only**: no live DHT sample since start | `{"detail":"no live dht samples yet"}` |
| 200 | otherwise (leaves/age always 200 when authorized) | bodies above |

### Rules for clients

- **Live only (rule).** Only live messages (retain=0) count, for `age_s`, `live_count` and every DHT sample. A retained message is the last known state, not proof that the device is alive. Retained replays after an API (re)connect never count and never reset an age.
- **Quiet leaves (F12).** The relay and sentinel state leaves publish only when they change. After an API restart their `age_s` is `null`, and on a quiet day it is large. Clients must never read a large age as "device down". Only the Mystique leaves, Sabretooth status and the DHT leaves are periodic.
- **`/telemetry/sabretooth/dht/stats` has no 504, by design.** Any future card works out staleness from `last.age_s` plus `api_mqtt.link`, never from the HTTP status. Keep-last-good does not apply to this route. The only non-200 states are 401, 500 and 503 "no live dht samples yet".
- **DHT11 resolution.** The DHT11 resolves 1 °C and 1 %. A `mean` shown to 1 decimal is an average of whole-number readings, not extra precision.
- **Frozen schema.** The field names of both routes are frozen under `schema_version: 1`. The v0.15 heat-trip ruling (≤ ~47 °C) cites `windows.*.max`.

```bash
B=http://192.168.68.109:8000
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/telemetry/leaves/age | python3 -m json.tool
printf 'header = "Authorization: Bearer %s"\n' "$MAGNETO_API_TOKEN" | curl -sS -K - $B/telemetry/sabretooth/dht/stats | python3 -m json.tool
curl -sS -o /dev/null -w '%{http_code}\n' $B/telemetry/leaves/age   # 401
```

- **Tests:** `tests/test_leaf_health.py` (16 tests: A1–A5 leaves/age, B1–B6 dht/stats, C1–C4 auth / OpenAPI / read-only / health, D1 worker end to end on a fake broker on 127.0.0.1; dummy token only). Version pins 0.111.0 -> 0.112.0, the "new paths" sets gain both paths (53 paths), and the `mqtt_cache.py` sha pin is updated; fixtures untouched.

## v1.61 — `GET /telemetry/mystique/power/stats` (0.116.0)

Read-only stats over the power_w ring magneto-api already keeps (`POWER_HISTORY_MAXLEN` 1800, live and restored samples). Bearer token like the other telemetry routes (`require_bearer_token`). No new topic, subscription, publish, or ACL change (49 exact topics, `SubscribeOnlyClient`). No Mosquitto, HA, firmware, client, or `state.json` format change. No new env var or dependency. `pyproject.toml` stays 0.11.0. Clients are parked.

`GET /telemetry/mystique/power/stats?window_s=N`. `window_s` is an int, default 3600, range 60–3600 (422 outside). 401 precedes 422. The window is closed: a sample counts iff `as_of_t - window_s <= t <= as_of_t`. A future `t` is excluded and not counted. 503 `{"detail":"no power_w history yet"}` when the window is empty. **No 504**, same as `/power/history`, `/power/continuity`, and `/dht/stats`. Staleness is `last.age_s`, `last.live`, and `api_mqtt`.

One locked copy of `_power_history` (the getter does not prune). `as_of_t`, one monotonic clock read, the power topic's live stamp, the link-down stamp, and the power TTL are taken under that same lock. Mean and median are exact rational arithmetic rounded half-even to 0.1 W (not `statistics.mean`, not a scaled `math.fsum`). `min` / `max` ties take the earliest `t`. `p95` is nearest-rank, index `ceil(0.95*n) - 1`. `last` is the newest in-window `t`; a duplicate `t` keeps the later ring position. `last.live` is the freshness of the topic receive (`age == ttl` is live; a TTL `<= 0` means any live receive since boot counts), not whether the selected sample was restored.

`persistence.ring_persist_capable` is true only when `MAGNETO_STATE_PATH` is set. It is capability, not a promise that the last minute was saved. `persistence.restored_samples_included` is true: restored ring rows are part of the stats. After a restart, `last.live` stays false until the next live `power_w`.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | int | 1 |
| `source` | str | `magneto-api receive of power_w (live and restored)` |
| `topic` | str | `qe/asteroid-m/mystique/power_w` |
| `as_of` / `as_of_t` | str ISO (`MAGNETO_TZ`) / float | read time; `as_of_t` and every `*_t` are 3 decimal places |
| `window_s` / `samples` | int / int | requested window; in-window count |
| `coverage.first_t` / `.last_t` / `.span_s` / `.largest_gap_s` | float / float / float / float\|null | `span_s = last_t - first_t`. Largest gap is null when `samples == 1` |
| `w.min` / `.min_t` / `.max` / `.max_t` / `.mean` / `.median` / `.p95` | float | watts at 0.1; times at 3 decimal places. Mean is not time-weighted and not energy |
| `last.w` / `.t` / `.age_s` / `.live` | float / float / float / bool | newest in-window sample; `live` is topic freshness |
| `api_mqtt.link` / `.down_for_s` | "up"\|"down" / float\|null | API's own broker session, from the same monotonic read |
| `persistence.ring_persist_capable` / `.restored_samples_included` | bool / bool | path configured / restored rows are included |

| Code | When | Body |
|---|---|---|
| 401 | missing or wrong bearer | `WWW-Authenticate: Bearer` |
| 422 | `window_s` outside 60–3600, or not an int | FastAPI validation (401 wins if the bearer is missing or wrong) |
| 503 | no in-window sample | `{"detail":"no power_w history yet"}` |
| 500 | `MAGNETO_API_TOKEN` unset | `{"detail":"MAGNETO_API_TOKEN is not configured"}` |
| 200 | otherwise | body above. Every number is finite |

```bash
# Unauthenticated (expect 401). The bearer proof is docs/v161-prove-steps.md:
# the token is read inside sudo and passed to curl on stdin, never on the command line.
curl -sS -o /dev/null -w '%{http_code}\n' \
  http://192.168.68.109:8000/telemetry/mystique/power/stats
```

- **Tests:** `tests/test_power_stats.py` (A1–A6 shape and window, B1–B6 empty / retained / link-down / restored, C1–C5 auth and pins, E1–E3 exact mean and median including repeated maxima, F1–F8 TTL and one clock read, D1 worker on a fake broker at 127.0.0.1; dummy token only). Version pins 0.115.0 -> 0.116.0, the new-path sets gain this path (56 paths), and the `mqtt_cache.py` sha pin is updated. Fixtures untouched.

## v1.64 — `GET /telemetry/mystique/energy/months` (0.117.0)

Read-only calendar-month kWh from the Lisbon-midnight `energy_wh` snapshots the API already keeps (400-day retention, no new storage). Bearer token like the other telemetry routes (`require_bearer_token`). No new topic, subscription, publish, or ACL change (49 exact topics, `SubscribeOnlyClient`). No Mosquitto, HA, firmware, client, or `state.json` format change. No new env var or dependency. `pyproject.toml` stays 0.11.0. `app/mqtt_cache.py`, `app/energy_snapshots.py`, and `app/bill_check.py` are unchanged. Clients are parked.

`GET /telemetry/mystique/energy/months?months=N`. `months` is an int, default 12, range 1–13 (422 outside). Parsing is FastAPI's default int query parsing, the same `Query` form as `/energy/days`. 401/500 precede 422. The rows are the current local month plus the previous `N−1` months, oldest first. Each past month uses the bill-check status order and Wh arithmetic (start snap at `M-01`, end snap at the next month's 1st). The current month uses the latest non-future snapshot on or after `M-01` and is `in_progress` (a missing start snap on the 1st itself is `pending`). `kwh` is always a float at 0.1 kWh, half-up. There is no cross-month kWh total and no EUR figure. **No 504.** Past snapshots stay valid during MQTT outages. The route does not read the live `energy_wh` value.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | int | 1 |
| `source` | str | `magneto-api Lisbon-midnight energy_wh snapshots` |
| `tz` | str | `MAGNETO_TZ` (default `Europe/Lisbon`) |
| `as_of` / `as_of_t` | str ISO / float | one clock read; `as_of_t` is 3 decimal places |
| `today` | str | local date |
| `months_requested` | int | parsed `months` |
| `snapshots.count` / `.first_day` / `.last_day` / `.retention_days` | int / str / str / int | non-future keys only; retention is 400 |
| `months[]` | object | `month`, `start_day`, `end_day`, `days_in_month`, `days_covered`, `status`, `reason`, `snap_start`, `snap_end`, `wh`, `kwh` |
| `status` | str | `ok`, `partial`, `unknown`, `pending`, or `in_progress` |
| `reason` | str or null | `missing snapshot` or `counter decreased` when `unknown`; otherwise null |
| `kwh` | float or null | `kwh_tenths(wh)`; null when `wh` is null |
| `totals.months_*` | int | one count per status, including `months_pending`; they sum to the row count |

| Code | When | Body |
|---|---|---|
| 401 | missing or wrong bearer | `WWW-Authenticate: Bearer` |
| 422 | `months` outside 1–13, or not an int | FastAPI validation (401/500 win if the bearer is missing, wrong, or the token is unset) |
| 503 | zone fails to load | `{"detail":"timezone unavailable"}` |
| 503 | zone loads, but no non-future snapshot | `{"detail":"no energy snapshots yet"}` |
| 500 | `MAGNETO_API_TOKEN` unset | `{"detail":"MAGNETO_API_TOKEN is not configured"}` |
| 200 | otherwise | body above |

```bash
# Unauthenticated (expect 401). The bearer proof is docs/v164-prove-steps.md:
# the token is read inside sudo and passed to curl on stdin, never on the command line.
curl -sS -o /dev/null -w '%{http_code}\n' \
  http://192.168.68.109:8000/telemetry/mystique/energy/months
```

- **Tests:** `tests/test_energy_months.py` (groups A–G in the v1.64 paper; dummy bearer `dummy-v164-not-a-token`; fake broker on 127.0.0.1 only). Version pins 0.116.0 -> 0.117.0, the new-path sets gain this path (57 paths). `mqtt_cache.py` sha pin unchanged.
- **Deploy:** [`docs/v164-prove-steps.md`](docs/v164-prove-steps.md). AFTER ids in that doc stay `FILL_AT_PR_HEAD` until the approved head is filled in.

## v1.70 — EDP bill-window pack (offline)

Read-only check of the 11 Oct–10 Nov 2026 EDP bill (347 kWh, electricity subtotal 65.60 €) against Mystique midnight `energy_wh` snapshots. Nothing in `app/` changes, and the served version stays 0.117.0. There is no new route, dependency, MQTT topic, or deploy.

Run it off the Pi, on the P1 line file, from a checkout of this branch. `--q1 yes` and `--q2 yes` are Helder's answers, relayed per Benje (00:33 WET 14 Nov 2026): no solar and no export, and the Countis measures the whole house after the main breaker. Leaving a flag off leaves that question unconfirmed; passing `no` records the answer as no. Either way the verdict cannot be PASS or FAIL.

```bash
python3 tools/bill_window_pack.py --p1 v170-p1.txt --start 2026-10-11 --end 2026-11-10 --billed-kwh 347 --billed-eur 65.60 --q1 yes --q2 yes
```

The verdict window is T-1 only: `[2026-10-10T23:00:00Z, 2026-11-11T00:00:00Z)`, 745 h. T-0 is diagnostic. Steps for Helder: [`docs/v170-prove-steps.md`](docs/v170-prove-steps.md). Tests: `tests/test_bill_window_pack.py`.

## v1.79 — memoized hour starts (0.118.0)

`list_hour_starts(day_iso, tz)` is pure in `(day_iso, tz)` and is now memoized with `functools.lru_cache(maxsize=128)` on a private tuple-returning helper. It returns a fresh list each call. There are no response shape, route, auth, or MQTT changes. `/energy/days`, `/energy/cost`, and `/energy/snapshot` at `days=31` are the main beneficiaries. Served version is 0.118.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_v179_hour_starts.py`. T1 equals a reference minute walk for every Lisbon day 2020-2030; T2 the returned list is fresh; T3 timing guard that fails on the pre-change code; T4 A/B response bytes identical across 2026-03-29 and 2026-10-25. Version pins 0.117.0 -> 0.118.0, and the `app/energy_hours.py` sha pin is updated.

## v1.80 — GET /state/persist (0.119.0)

Authed, read-only saver counters for `MAGNETO_STATE_PATH`, kept in memory and reset on restart (never written to `state.json`). Always 200 when authorized; when persistence is disabled the body has `enabled: false`, zero counts and null `bytes_last` / `last_*`. Keys: `enabled`, `interval_s`, `writes_ok`, `writes_failed`, `skipped_unchanged`, `bytes_last`, `bytes_total`, `last_write_t`, `last_write_age_s`, `last_error`, `last_error_t`. `last_error` is the exception class name only (never the message or the path). A failed write sets `last_error` / `last_error_t`; the next successful write clears both to null. `writes_failed` stays cumulative until restart. Only saves through `save_payload` (the 60 s worker and `save_state_now`) are counted; the shutdown flush is not. No MQTT, route-shape or `state.json` changes elsewhere. Served version is 0.119.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_state_persist_stats.py` S1-S10 (auth, disabled shape, real writes and bytes, skip path, fail then clear-on-success, real `state_worker`, observe-only, no token/path in body, OpenAPI GET only, fail/success/fail/success sequence). Version pins 0.118.0 -> 0.119.0; path count 57 -> 58.

## v1.83 — GET /telemetry/mystique/energy/midnights (0.120.0)

Authed, read-only list of the stored Lisbon-midnight `energy_wh` readings (the same snapshots `/energy/bill-check` and `/energy/months` use), one row per local day, oldest first, ending today. Query `days` default 31, range 1-400 (422 outside; 401/500 precede 422). Row keys: `date`, `wh`, `kwh` (`wh/1000`, 3 dp), `t` (local ISO time of the reading used), `late`; a day without a stored snapshot has nulls. Future-dated keys stay stored and are hidden. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504. Nothing is written, no MQTT change. Served version is 0.120.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_energy_midnights.py` (shape, default/max, DST, future keys, empty/zone order, auth/422, no 504, no side effects, parity with `/energy/months` `snap_start`, pins). Version pins 0.119.0 -> 0.120.0; path count 58 -> 59.

## v1.86 — GET /telemetry/mystique/energy/months/cost (0.121.0)

Authed, read-only EUR per calendar month: the `/energy/months` rows (same snapshots, same statuses) priced at the locked EDP tariff of `/energy/bill-check` (`0.1638` EUR/kWh + `0.2833` EUR/day, no VAT; `app/bill_check.py:28-29`). Query `months` default 12, range 1-13 (422 outside; 401/500 precede 422). Row keys: `month`, `start_day`, `end_day`, `days_in_month`, `days_covered`, `status`, `reason`, `wh`, `kwh` (as `/energy/months`), plus `energy_eur`, `power_eur`, `total_eur`. **One rounding rule, the bill-check rule above (`eur = round_half_up(kWh x 0.1638) + round_half_up(days x 0.2833)`, per term to the cent):** per row `energy_eur` is the row's own 0.1 kWh value times the price, `power_eur` is `days_covered` times the daily price (`days_covered` is the days between the two bounding snapshots: the whole month for a past month, the days so far for the current one), and `total_eur` is their sum, so a row equals `/energy/bill-check` `our_eur` for the same period. `totals` are sums of the already rounded rows over the `months_priced` months only (`months_priced`, `months_unpriced`, `kwh`, `energy_eur`, `power_eur`, `total_eur`, plus the per-status counts); when `months_unpriced` > 0 the total leaves those months out (a lower bound for the window), and every total is null when no month is priced. `totals.kwh` is an integer when whole (`245`), as in `/energy/cost`, while a row's `kwh` is a float (`100.0`). A month with no kWh (`pending`, `unknown`) or covering 0 days has null EUR, and a `partial` or `in_progress` month is priced and keeps its `status`. The current month is priced over the days up to its newest stored snapshot and has no stale flag in this slice: compare `snapshots.last_day` with `today` to see how old that snapshot is. This differs on purpose from `/energy/cost`, which rounds per day: for 30 days of 5850 Wh (175.5 kWh) this route gives 28.75 + 8.50 = 37.25 and `/energy/cost` gives 28.80 + 8.50 = 37.30. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). Nothing is written, no MQTT change. Served version is 0.121.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_energy_months_cost.py` (shape, default/range, half-up rounding, bill-check parity, the `/energy/cost` divergence, statuses, totals, parity with `/energy/months`, auth/422/503, no 504, UTC / Europe/Lisbon / America/Los_Angeles, DST months, no side effects, pins). Version pins 0.120.0 -> 0.121.0; path count 59 -> 60.

## v1.89 — GET /telemetry/mystique/energy/window (0.122.0)

Authed, read-only kWh between two local calendar dates: `GET /telemetry/mystique/energy/window?start=YYYY-MM-DD&end=YYYY-MM-DD`. The window is the days `start`..`end`, both inclusive, in `MAGNETO_TZ` (default Europe/Lisbon); as instants it is [local midnight of `start`, local midnight of `end` + 1). Its two readings are the stored Lisbon-midnight `energy_wh` snapshots of `start` and of `end` + 1 (the `/energy/bill-check` rule), returned as `snap_start` and `snap_end` (`date`, `wh`, `t`, `late`); `wh` is their exact difference and `kwh` is that difference at 0.1 kWh, half-up (the same tenths as bill-check `our_kwh`). There is no interpolation and no nearest-reading fallback. Status: `ok`; `partial` when a boundary snapshot is late (`late` true; `kwh` still given); `pending` when `end` + 1 is after today, or is today and its snapshot is not stored yet; `unknown` with `missing snapshot` when a boundary snapshot is absent (for example a `start` before the stored history), or with `counter decreased` when any stored snapshot from `start` to `end` + 1 is lower than the one before it (a meter reset or register rollover inside the window; bill-check compares the two boundaries only). The reset check sees only stored snapshots; a reset during a gap in the stored days is not detected (a window whose interior days are all missing compares only its two boundaries). `wh` and `kwh` are null unless the status is `ok` or `partial`. Both parameters are required: 422 when missing or not `YYYY-MM-DD` with ASCII digits, and 422 `bad date`, `date out of bounds` (2020-01-01..2100-12-31), `end before start` or `period too long` (more than 400 days), the bill-check reasons. 401/500 precede 422; 422 precedes 503 `timezone unavailable`, which precedes 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). No stale flag: compare `snapshots.last_day` with `today`. kWh only, no EUR on this route. Nothing is written, no MQTT change. Served version is 0.122.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_energy_window.py` (shape, required and bounded dates, inclusive end, half-up tenths, bill-check parity, empty/pending/unknown/partial, interior reset, DST days, UTC / Europe/Lisbon / America/Los_Angeles, midnight edge, auth/422/503, no 504, one read, no side effects, pins). Version pins 0.121.0 -> 0.122.0; path count 60 -> 61.

## v1.95 — GET /telemetry/mystique/energy/weeks (0.123.0)

Authed, read-only kWh per ISO-8601 calendar week: `GET /telemetry/mystique/energy/weeks?weeks=N`, oldest week first, ending with the current week. A week is Monday..Sunday in `MAGNETO_TZ` (default Europe/Lisbon); as instants it is [local Monday 00:00, next local Monday 00:00), so a DST week is 167 h or 169 h but always 7 days. The label is the ISO week-numbering year and week, `YYYY-Www` (for example `2026-W53` is 2026-12-28..2027-01-03, and `2025-W01` starts 2024-12-30), never the calendar year. Its two readings are the stored Lisbon-midnight `energy_wh` snapshots of the Monday and of the next Monday (the `/energy/months` rule with Monday for the 1st), returned as `snap_start` and `snap_end`; `wh` is their exact difference and `kwh` that difference at 0.1 kWh, half-up. There is no interpolation and no nearest-reading fallback. Query `weeks` default 8, range 1-57 (422 outside or not an integer; 401/500 precede 422). Parsing is the same lax integer parsing as `/energy/months`: `8_0` is read as 80, an NBSP or a tab is accepted, a repeated `weeks` keeps the last value so an invalid first copy is ignored, and the name is case-sensitive (`Weeks` is ignored). Row keys: `week`, `start_day`, `end_day`, `days_in_week`, `days_covered`, `status`, `reason`, `snap_start`, `snap_end`, `wh`, `kwh`. Status, the `/energy/months` set: `ok`; `partial` when a boundary snapshot of a past week is late; `pending` when the closing Monday is today and its snapshot is not stored yet, or the current week starts today without a snapshot; `in_progress` for the current week, closed at the newest stored snapshot on or before today; `unknown` with `missing snapshot`, or with `counter decreased` when any stored snapshot from the Monday to the closing reading is lower than the one before it (a reset during a gap in the stored days is not detected; `/energy/months` compares its two boundaries only). `totals` counts rows per status. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). No stale flag: compare `snapshots.last_day` with `today`. An `in_progress` row's kWh covers `start_day`..`snapshots.last_day` only; clients must show `days_covered` or the `snap_end` date, because a stale feed can show 0.0 kWh. kWh only, no EUR. Nothing is written, no MQTT change. Served version is 0.123.0. `pyproject.toml` stays 0.11.0.

- **Tests:** `tests/test_energy_weeks.py` (shape, default/range, ISO labels incl. W53 and W01 in December, year edge, Monday-to-Monday readings, window parity, DST weeks, Lisbon vs UTC Monday, missing midnights, statuses, current partial week, interior reset, auth/422/503, no 504, one read, no side effects, pins). Version pins 0.122.0 -> 0.123.0; path count 61 -> 62.

## v1.98 — GET /telemetry/mystique/energy/weeks/cost (0.124.0)

Authed, read-only EUR per ISO-8601 calendar week: `GET /telemetry/mystique/energy/weeks/cost?weeks=N`. It prices the `/energy/weeks` rows (same snapshots, same statuses, same `weeks` query: default 8, range 1-57, the same lax integer parsing) at the locked EDP tariff of `/energy/bill-check` (`0.1638` EUR/kWh + `0.2833` EUR/day, no VAT; `app/bill_check.py:28-29`). Row keys, in order: `week`, `start_day`, `end_day`, `days_in_week`, `days_covered`, `status`, `reason`, `wh`, `kwh`, `energy_eur`, `power_eur`, `total_eur`. `snap_start` and `snap_end` are not repeated. **One rounding rule, the bill-check rule, per week:** `energy_eur` is the row's own 0.1 kWh value times the price, `power_eur` is `days_covered` times the daily price, and `total_eur` is the sum of those already rounded terms (rounding the raw sum is a different number: 0.2 kWh over 7 days is 0.03 + 1.98 = 2.01, while the raw sum rounds to 2.02). A row equals `eur_for(kwh, days_covered)` and `/energy/bill-check` `our_eur` for Monday..Sunday. 175.0 kWh is 28.67 + 1.98 = 30.65 (float `round()` gives 28.66). `ok` and `partial` weeks are priced and keep their status. `in_progress` is priced over `days_covered`, not over 7. When `days_covered` is 0 (Monday, only Monday's snapshot) the three EUR fields are null, never 0.00. `pending` and `unknown` (`missing snapshot` or `counter decreased`) are null. A measured 0 kWh week is `ok` with energy 0.00 and power 1.98. DST weeks stay 7 calendar days (2026-W13 is 167 h and 2026-W43 is 169 h; both pay 7 x 0.2833). `totals` key order is the months/cost order, not the `/energy/weeks` totals order: `weeks_ok`, `weeks_partial`, `weeks_in_progress`, `weeks_pending`, `weeks_unknown`, then `weeks_priced`, `weeks_unpriced`, `kwh`, `energy_eur`, `power_eur`, `total_eur`. Totals are sums of the already rounded priced rows (`totals.kwh` is an integer when whole); when `weeks_unpriced` > 0 the total leaves those weeks out (a lower bound for the window), and `kwh` / `energy_eur` / `power_eur` / `total_eur` are null when no week is priced. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.124.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 62 -> 63.

Worked example, replayable seed: clock Wednesday 2026-12-09 12:00 Europe/Lisbon; one snapshot every local day from 2026-10-12 through 2026-12-09, `late` false. Anchor cumulative Wh, and every other day copies the previous anchor: 1_000_000 on 2026-10-12, 1_008_000 on 2026-10-19, 1_016_500 on 2026-10-26, 1_025_100 on 2026-11-02, 1_033_800 on 2026-11-09, 1_042_600 on 2026-11-16, 1_051_500 on 2026-11-23, 1_060_500 on 2026-11-30, 1_069_600 on 2026-12-07, 1_072_200 on 2026-12-09. Default 8 weeks: 2026-W43..W49 are `ok` over 7 days at 8.5, 8.6, 8.7, 8.8, 8.9, 9.0, 9.1 kWh (energy 1.39, 1.41, 1.43, 1.44, 1.46, 1.47, 1.49; power 1.98); 2026-W50 is `in_progress` over 2 days at 2.6 kWh (0.43 + 0.57 = 1.00). Totals: 7 ok, 1 in_progress, 8 priced, 64.2 kWh, 10.52, 14.43, 24.95.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched/unpowered; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_energy_weeks_cost.py` (shape and totals key order, default/range, lax parsing, half-up rounding, bill-check parity, the `/energy/cost` divergence, statuses, the worked-example seed above, totals, parity with `/energy/weeks` and `/energy/months/cost`, auth/422/503, no 504, UTC / Europe/Lisbon / America/Los_Angeles, DST weeks, no side effects, pins). Version pins 0.123.0 -> 0.124.0; path count 62 -> 63.

## v1.101 — GET /telemetry/mystique/energy/window/cost (0.125.0)

Authed, read-only EUR for one local calendar window: `GET /telemetry/mystique/energy/window/cost?start=YYYY-MM-DD&end=YYYY-MM-DD`. It prices the `/energy/window` body (same snapshots, same statuses, same `start`/`end` query, both inclusive, 1..400 days, `2020-01-01`..`2100-12-31`) at the locked EDP tariff of `/energy/bill-check` (`0.1638` EUR/kWh + `0.2833` EUR/day, no VAT; `app/bill_check.py:28-29`). Response keys, in order: `schema_version`, `source`, `tz`, `as_of`, `as_of_t`, `today`, `start`, `end`, `days`, `status`, `reason`, `late`, `priced`, `wh`, `kwh`, `energy_eur`, `power_eur`, `total_eur`, `prices`, `snap_start`, `snap_end`, `snapshots`. `snap_start` and `snap_end` are kept verbatim from `/energy/window`. **One rounding rule, the bill-check rule:** `energy_eur` is the window's own 0.1 kWh value times the price, `power_eur` is `days` times the daily price, and `total_eur` is the sum of those already rounded terms (rounding the raw sum is a different number: 0.2 kWh over 7 days is 0.03 + 1.98 = 2.01, while the raw sum rounds to 2.02). A priced window equals `eur_for(kwh, days)` and `/energy/bill-check` `our_eur` for the same period. 175.0 kWh over 30 days is 28.67 + 8.50 = 37.17 (float `round()` gives 28.66). A measured 0.0 kWh day is `ok` with energy 0.00 + 0.28 = 0.28. `ok` and `partial` windows are priced (`priced` true) and keep their status (`partial` keeps `late` true). `pending` and `unknown` (`missing snapshot` or `counter decreased`) have `priced` false and all three EUR fields null, never 0.00. DST single days stay 1 calendar day: 2026-03-29 is 23 h and 2026-10-25 is 25 h, both `days` 1 and `power_eur` 0.28. Half-up is not half-even: 50 days times 0.2833 is 14.165, which rounds to 14.17 (half-even would give 14.16). 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.125.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 63 -> 64.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched/unpowered; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_energy_window_cost.py` (shape and ordered keys, prices block, snap parity with `/energy/window`, half-up rounding, bill-check parity, statuses, DST 23 h / 25 h single days, the 50-day half-cent tie, bill-window fixtures, auth/422/503, no 504, UTC / Europe/Lisbon / America/Los_Angeles, no side effects, pins). Version pins 0.124.0 -> 0.125.0; path count 63 -> 64.

## v1.104 — GET /telemetry/mystique/energy/daily (0.126.0)

Authed, read-only per-day kWh only: `GET /telemetry/mystique/energy/daily?days=N`. Query `days` default `31`, range `1..399` (422 outside or not an integer; 401/500 precede 422). The body lists the last `N` local calendar days in `MAGNETO_TZ` (default Europe/Lisbon), oldest first, ending today. Each row is the `/energy/window` body for `start` = `end` = that day: readings are the stored Lisbon-midnight `energy_wh` snapshots of the day and of the next day; `wh` is their exact difference and `kwh` that difference at 0.1 kWh, half-up. Row keys, in order: `day`, `status`, `reason`, `late`, `wh`, `kwh`. There are no `snap_start` / `snap_end` objects and no EUR or tariff fields. Status uses the `/energy/window` order: `unknown` / `missing snapshot` when the day's snapshot is absent and the day is before today; `pending` when the next midnight is still ahead, or is today and its snapshot is not stored yet; `unknown` / `missing snapshot` when a boundary snapshot is absent; `unknown` / `counter decreased` when the next reading is lower; `partial` when a boundary snapshot is late; `ok` otherwise. `wh` and `kwh` are null unless the status is `ok` or `partial` (a measured 0 Wh day is `ok` with `wh` 0 and `kwh` 0.0). `totals` counts rows per status (`days_ok`, `days_partial`, `days_unknown`, `days_pending`) and sums to `days_requested`. Future-dated keys stay stored and are hidden. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.126.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 64 -> 65.

- **Tests:** `tests/test_energy_daily.py` (auth/422/503 order, default/range, oldest-first dense rows, yesterday-missing vs pending, statuses, half-up tenths, late pairs, `/energy/window` parity including DST 23 h / 25 h, leap day and year boundary, totals, key order, zero EUR keys, no 504, one read, pins). Version pins 0.125.0 -> 0.126.0; path count 64 -> 65.

## v1.107 — GET /telemetry/mystique/energy/daily/cost (0.127.0)

Authed, read-only EUR per local calendar day: `GET /telemetry/mystique/energy/daily/cost?days=N`. It prices the `/energy/daily` rows (same snapshots, same statuses, same `days` query: default `31`, range `1..399`, 422 outside or not an integer; 401/500 precede 422) at the locked EDP tariff of `/energy/bill-check` (`0.1638` EUR/kWh + `0.2833` EUR/day, no VAT; `app/bill_check.py:28-29`). Top-level keys, in order: `schema_version`, `source`, `tz`, `as_of`, `as_of_t`, `today`, `days_requested`, `prices`, `snapshots`, `days`, `totals`. `prices` is `energy_eur_per_kwh` 0.1638, `power_eur_per_day` 0.2833, `source` `bill_check`, `vat_included` false, and rounding `per day, half-up to 0.01: energy = kwh x price, power = 1 x price, total = energy + power`. Row keys, in order: `day`, `status`, `reason`, `late`, `wh`, `kwh`, `energy_eur`, `power_eur`, `total_eur`. Per-row `priced` is omitted. **One rounding rule, the bill-check rule, per day:** `energy_eur` is the row's own 0.1 kWh value times the price, `power_eur` is 1 times the daily price (`0.28`), and `total_eur` is the sum of those already rounded terms. A priced row equals `eur_for(kwh, 1)` and `/energy/window/cost` for `start` = `end` = that day, including Lisbon DST days 2026-03-29 (23 h) and 2026-10-25 (25 h), both still 1 calendar day with `power_eur` 0.28. `ok` and `partial` days are priced and keep their status. `pending` and `unknown` (`missing snapshot` or `counter decreased`) have all three EUR fields null, never 0.00 and never 0.28. A measured 0 Wh day is `ok` with `kwh` 0.0 and 0.00 + 0.28 = 0.28. Half-up is not half-even: 75.0 kWh times 0.1638 is 12.285, which rounds to 12.29 (half-even would give 12.28). `totals` key order matches months/cost and weeks/cost (`energy_weeks_cost.py:77-89`), not the `/energy/daily` totals order: `days_ok`, `days_partial`, `days_pending`, `days_unknown`, then `days_priced`, `days_unpriced`, `kwh`, `energy_eur`, `power_eur`, `total_eur`. Totals are sums of the already rounded priced rows; 30 priced days give `totals.power_eur` 8.4, equal to `sum(row.power_eur)`, not 8.50. When `days_priced` is 0 (for example `days=1` where today is `pending`) `kwh` / `energy_eur` / `power_eur` / `total_eur` are null, never 0.0. Teca N-3: `totals.kwh` is emitted with `_emit_kwh` and is `int | float | null` (an exact integer when whole, a float otherwise), while per-day `row["kwh"]` from `build_daily` is `float | null`. 503 `timezone unavailable` before 503 `no energy snapshots yet`; no 504 (snapshots only, no live `energy_wh` needed). Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.127.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 65 -> 66.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_energy_daily_cost.py` (shape and ordered keys, prices block, default/range, half-up rounding including the 75.0 kWh tie, bill-check and `/energy/window/cost` parity including DST 23 h / 25 h, statuses, measured 0 Wh, totals additivity, `totals.kwh` int/float/null, auth/422/503, no 504, one read, no mutation, pins). Version pins 0.126.0 -> 0.127.0; path count 65 -> 66.

## v1.110 — GET /telemetry/sabretooth/dht/history (0.128.0)

Authed, read-only Sabretooth DHT time series: `GET /telemetry/sabretooth/dht/history?window_s=N`. Query `window_s` default `3600`, range `60..86400` (422 outside or not an integer; 401/500 precede 422). The body is built from the existing memory-only `DhtStats` ring (`app/leaf_health.py`) with one lock-consistent shallow copy and no prune. Top-level keys, in order: `schema_version`, `source`, `as_of`, `as_of_t`, `window_s`, `covered_s`, `complete`, `truncated`, `counter`, `api_mqtt`, `last`, `temperature_c`, `humidity_pct`, `ring`. `schema_version` is 1 and `source` is `dht_stats_ring`. `temperature_c` and `humidity_pct` are independent `{count, min, max, last, samples}` objects; `samples` is oldest-first `[[t, value], ...]` with `t = round(wall, 3)`. A sample is eligible for the 24 h ring iff `isfinite(mono, wall, value)` and `now_mono - 86400 <= mono <= now_mono`. Window membership is `now_mono - window_s < mono <= now_mono`. Empty 24 h ring (including retained-only, all-expired, and future-skewed-only) -> 503 `{"detail":"no live dht samples yet"}`. A non-empty 24 h ring with zero samples in a narrow window -> 200 with `count` 0 and `min`/`max`/`last` null. `/dht/history` deliberately tightens all-expired rings to read-only 503, whereas `/dht/stats` prunes and returns 200. No 504: past samples stay valid during MQTT outages; staleness is `last.age_s` plus `api_mqtt`. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.128.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 66 -> 67.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_dht_history.py` (shape and ordered keys, default/range, window bounds, oldest-first samples, `/dht/stats` parity on live rings, auth/422/503, no 504, TZ/DST, non-finite and future-skew, read-only immutability, OpenAPI/version/README, frozen pins). Version pins 0.127.0 -> 0.128.0; path count 66 -> 67.

## v1.116 — GET /telemetry/sabretooth/led/mode (0.129.0)

Authed, read-only Sabretooth LED strip modes: `GET /telemetry/sabretooth/led/mode`. Always 200 when authorized. Two exact retained subscriptions, `qe/asteroid-m/sabretooth/led/asteroid-m/mode/state` and `qe/asteroid-m/sabretooth/led/outdoor/mode/state`, in that strip order. Payloads are validated as raw bytes: length greater than 16 is rejected before decode; decode is strict UTF-8; only the exact unstripped values `solid` and `christmas` are accepted. Invalid payloads keep the previous mode, increment `rejects`, and emit a rate-limited warning (60 s, at most 16 sanitised characters). Top-level keys, in order: `schema_version`, `status`, `status_link_down`, `strips`. Each strip row keys, in order: `id`, `mode`, `last_seen_t`, `age_s`, `from_retained`, `stale`, `rejects`. `status` and `status_link_down` follow `/telemetry/sabretooth/relays` (`status` is null when no status has arrived yet, or when the API MQTT link has been down past `link_grace_s()`). `age_s` is informational (`round(max(0.0, now - last_seen_t), 1)`, or null) and never drives `stale`. `stale` is true when status is not `online`, the link is down past grace, the strip has not been seen since the last (re)connect, or `mode` is `unknown`. Live LED payloads are not stamped on `/telemetry/leaves/age` (`live_count` stays 0). Nothing is written and nothing is published. Served version is 0.129.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 67 -> 68.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_led_mode.py` (happy path retained and live, cold start, partial strip, LWT offline, link-down past grace, reconnect `seen_since_connect` reset, invalid payload forms, switchboard ignored, auth 500/401, 405 on POST/PUT/DELETE, `application/json` with no `Cache-Control`, OpenAPI/version, leaves/age live_count 0, ordered keys, read-only guards, frozen pins, sibling regression, mutant kills M1..M12, JSON fixtures). Version pins 0.128.0 -> 0.129.0; path count 67 -> 68.

## v1.119 — GET /telemetry/sabretooth/link-health/transitions (0.130.0)

Authed, read-only Sabretooth link-health transitions: `GET /telemetry/sabretooth/link-health/transitions?window_s=N&limit=M`. Query `window_s` default `86400`, range `60..86400`; `limit` default `200`, range `1..500` (422 outside or not an integer; 401/500 precede 422). Always 200 when authorized. The body is built from the existing memory-only `SabretoothLinkTracker` ring (`app/sabretooth_link.py`) with one lock-consistent shallow copy and no prune. Top-level keys, in order: `schema_version`, `source`, `topic`, `as_of`, `as_of_t`, `state`, `stale_reason`, `window_s`, `limit`, `covered_s`, `complete`, `total_in_window`, `returned`, `truncated`, `limit_truncated`, `ring_truncated`, `order`, `counter`, `api_mqtt`, `ring`, `transitions`. `schema_version` is 1 and `source` is `sabretooth_link_ring`. Transition item keys, in order: `seq`, `at`, `t`, `age_s`, `kind`, `counted`, `from_state`, `to_state`, `api_down_before`, `api_down_after`. All six ring kinds are returned (`counted` is true only for `flip_online` and `flip_offline`). Window membership is `now_mono - window_s < mono <= now_mono`. Transitions are newest-first; equal `mono` keeps reverse insertion order. `complete` is true iff the process has been up for at least `window_s` with zero ring-cap evictions inside `window_s`. No 503 and no 504: past transitions stay valid during MQTT outages; staleness is `state` / `stale_reason` plus `api_mqtt`. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.130.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 68 -> 69.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_sabretooth_link_transitions.py` (shape and ordered keys, default/range, window bounds, newest-first order, `_anchor` fold, truncation flags, auth/422, no 503/504, TZ/DST, non-finite and future-skew, read-only immutability, OpenAPI/version/README, frozen pins, mutant kills M1..M16, JSON fixtures). Version pins 0.129.0 -> 0.130.0; path count 68 -> 69.

## v1.122 — GET /telemetry/mystique/power/continuity/gaps (0.131.0)

Authed, read-only Mystique power_w continuity gaps: `GET /telemetry/mystique/power/continuity/gaps?window_s=N&limit=M`. Query `window_s` default `3600`, range `60..3600`; `limit` default `200`, range `1..500` (422 outside or not an integer; 401/500 precede 422). 503 `{"detail":"no power_w history yet"}` when no sample falls in the window (same detail as `/telemetry/mystique/power/continuity`). The classified hole list is the frozen v1.58 assembler output (`app/mystique_continuity.py` `_assemble`), exposed newest-first with one lock-consistent shallow copy and no prune. Top-level keys, in order: `schema_version`, `source`, `topic`, `as_of`, `as_of_t`, `gap_threshold_s`, `window_s`, `limit`, `counter`, `api_mqtt`, `window`, `ring`, `total_gaps`, `returned`, `truncated`, `limit_truncated`, `ring_truncated`, `order`, `gaps`. Gap item keys, in order: `seq`, `kind`, `start`, `end`, `t0`, `t1`, `dur_s`, `start_age_s`, `open`. `seq` is the 1-based chronological index. `kind` is `api_gap`, `disconnect`, or `gap`. `open` is true only on a real tail hole (`window.sessions.open == 0` and the hole is newest in the full list). `truncated` is `limit_truncated or ring_truncated`. Parity with the aggregate continuity route holds for the same snapshot: `api_gaps`, `disconnects`, `api_gap_s`, and `gap_s` match the classified list. No 504: past samples stay valid during MQTT outages. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.131.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 69 -> 70.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_mystique_continuity_gaps.py` (shape and ordered keys, default/range, window and limit bounds, newest-first order, truncation flags, auth/422/503, no 504, TZ/DST, read-only immutability, OpenAPI/version/README, frozen pins, parity P1..P7, mutant kills M1..M20, JSON fixtures). Version pins 0.130.0 -> 0.131.0; path count 69 -> 70.

## v1.125 — GET /telemetry/sabretooth/dht/continuity (0.132.0)

Authed, read-only Sabretooth DHT receive gaps: `GET /telemetry/sabretooth/dht/continuity?window_s=N&limit=M`. Query `window_s` default `3600`, range `60..86400`; `limit` default `200`, range `1..500` applied per field (422 outside or not an integer; 401/500 precede 422). 503 `{"detail":"no live dht samples yet"}` when neither 24 h DHT ring has an eligible live sample (same detail as `/telemetry/sabretooth/dht/history`). A requested window with no samples inside it is 200 when the 24 h ring still has older eligible samples. The body is built from the existing memory-only `DhtStats` rings (`app/leaf_health.py`) with one lock-consistent shallow copy and no prune. Top-level keys, in order: `schema_version`, `source`, `topics`, `as_of`, `as_of_t`, `gap_threshold_s`, `window_s`, `limit`, `counter`, `api_mqtt`, `window`, `ring`, `order`, `truncated`, `limit_truncated`, `ring_truncated`, `temperature_c`, `humidity_pct`. Field-block keys, in order: `samples`, `first_sample_t`, `last_sample_t`, `last_age_s`, `open`, `total_gaps`, `returned`, `api_gaps`, `sensor_gaps`, `gap_s`, `api_gap_s`, `max_gap_s`, `truncated`, `limit_truncated`, `ring_truncated`, `gaps`. Gap item keys, in order: `seq`, `kind`, `start`, `end`, `t0`, `t1`, `dur_s`, `start_age_s`, `open`. `seq` is the 1-based chronological index per field. `kind` is `api_gap` or `sensor_gap`. A hole is listed iff its monotonic duration is strictly greater than `gap_threshold_s` (`MAGNETO_STALE_TTL_S`, default 30; `<= 0` or non-finite falls back to 30.0). `open` is true only on a real tail hole. `window.covered_s` is `round(min(window_s, uptime), 1)` and `window.complete` compares the unrounded covered duration with `window_s`. `gap_s`, `api_gap_s`, and `max_gap_s` are rounded to 1 decimal; `dur_s`, `t0`, and `t1` stay unrounded. `truncated` is `limit_truncated or ring_truncated`. No 504: past samples stay valid during MQTT outages. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.132.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 70 -> 71.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_sabretooth_dht_continuity.py` (shape and ordered keys, default/range, window and limit bounds, newest-first order, truncation flags, auth/422/503, no 504, TZ/DST, read-only immutability, OpenAPI/version/README, frozen pins, `/dht/history` parity, mutant kills M1..M20, JSON fixtures). Version pins 0.131.0 -> 0.132.0; path count 70 -> 71.

## v1.128 — GET /telemetry/mystique/energy/hours/cost (0.133.0)

Authed, read-only Mystique hourly energy cost: `GET /telemetry/mystique/energy/hours/cost`. No query parameters (a stray query string is ignored; no 422). The body prices the existing `/telemetry/mystique/energy/hours` snapshot (today + yesterday, per Europe/Lisbon local hour) in EUR at the locked EDP energy tariff `0.1638 EUR/kWh` (ex-VAT). Hourly rows carry `energy_eur` only: the standing charge (`0.2833 EUR/day`) is echoed in `prices` and never allocated to an hour. Unknown hours (`wh == 0` and `partial: true`) have `energy_eur: null`, never `0.00`. A measured-zero hour (`wh == 0` and `partial: false`) is `0.0`. Pricing uses raw `wh` (`round_half_up((wh / 1000) x 0.1638, 0.01)`), not the displayed 0.1 kWh tenths. Each day `energy_eur` is the sum of its already-rounded priced hourly values, `null` when no hour is priced, with `lower_bound` true when any hour is unpriced or partial. Top-level keys, in order: `schema_version`, `tz`, `as_of`, `prices`, `today`, `yesterday`. Day-block keys, in order: `day`, `day_start`, `total`, `partial`, `since`, `hours_priced`, `hours_unpriced`, `hours_partial`, `energy_eur`, `lower_bound`, `buckets`. Bucket keys, in order: `start`, `kwh`, `wh`, `partial`, `in_progress`, `energy_eur`. Error order equals `/energy/hours`: 401/500, then 503 `no energy_wh yet`, then 504 stale `energy_wh`, then 503 `no energy hours yet`. The getter takes one `mc._lock` around `snapshot_hours` with zero awaits inside; pricing runs after release. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.133.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 71 -> 72.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_energy_hours_cost.py` (AST single-lock first, ordered keys, pricing literals, `/energy/hours` parity P1..P8, auth/error order, 405, DST 23 h / 25 h, read-only immutability, OpenAPI/version/README, frozen pins, mutant kills M1..M20, JSON fixtures). Version pins 0.132.0 -> 0.133.0; path count 71 -> 72.

## v1.131 — GET /loadshed/dryrun/table (0.134.0)

Authed, read-only load-shed DRY-RUN priority table: `GET /loadshed/dryrun/table`. No query parameters (a stray query string is ignored; no 422). The body shows the table the evaluator has already loaded (`Engine.table`), not a fresh file read: sheddable K only, ascending `shed_order`, with `mode`, `config_error`, `table_n` and the current `held_reason`. `never_shed` entries are not served. `mode: "off"` (unset, blank, `off`, or any bad mode) returns `entries: []`, `table_n: 0`, `held_reason: null`. Always 200 when authorized; no 503/504 data gate. Top-level keys, in order: `mode`, `config_error`, `table_n`, `held_reason`, `dryrun`, `entries`. Entry keys, in order: `shed_order`, `slot`, `k`, `label`, `min_off_s`, `min_on_s`. The getter takes one `mc._lock` around `_loadshed_engine()` and the copy of `Engine.table` / `held_reason` with zero awaits inside; shaping runs after release. Zero engine ticks, nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.134.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 72 -> 73.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_loadshed_dryrun_table.py` (AST single-lock first, ordered keys, config-state matrix DT1..DT16, `/loadshed/dryrun` parity P1..P7, auth/405, loaded-not-file semantics, read-only immutability, OpenAPI/version/README, frozen pins, mutant kills M1..M22, JSON fixtures). Version pins 0.133.0 -> 0.134.0; path count 72 -> 73.

## v1.134 — GET /telemetry/mystique/energy/pending (0.135.0)

Authed, read-only Mystique confirm-before-accept pending energy candidate: `GET /telemetry/mystique/energy/pending`. No query parameters (a stray query string is ignored; no 422). The body reports the in-memory candidate already held by `energy_today` (`_pending_*`) plus whether `effective_meter_wh()` is masking the served meter. Always 200 when authorized; idle and no-baseline states are valid answers (no 503/504). A candidate aged past `CARRY_OVER_S = 900.0 s` is reported as `pending: true`, `expired: true`, `expire_remaining_s: 0.0` and is **not** cleared on read. Top-level keys, in order: `schema_version`, `pending`, `meter_masked`, `accepted_last_wh`, `base_wh`, `latest_wh`, `delta_from_accepted_wh`, `direction`, `count`, `confirm_min_count`, `confirm_min_span_s`, `carry_over_s`, `first_t`, `last_t`, `span_s`, `age_s`, `idle_s`, `confirm_span_remaining_s`, `expire_remaining_s`, `expired`. The getter takes one `mc._lock` and copies pending/state scalars with zero awaits inside; shaping runs after release. Nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.135.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 73 -> 74.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_energy_pending.py` (AST single-lock first, ordered keys, behavioral matrix EP1..EP16, invariants P1..P10, auth/405, read-only non-mutation including aged-past-15-min expiry, sibling-route invariance, OpenAPI/version/README, frozen pins, mutant kills M1..M22, JSON fixtures). Version pins 0.134.0 -> 0.135.0; path count 73 -> 74.

## v1.137 — GET /loadshed/dryrun/active (0.136.0)

Authed, read-only load-shed DRY-RUN active would-shed set: `GET /loadshed/dryrun/active`. No query parameters (a stray query string is ignored; no 422). The body reports the in-memory would-shed set already held by `Engine.shed`, with dwell, `min_off` remaining, the next-restore K, restore blockers (`gate`, `raised`, `clear_run`, `restore_cooldown`, `settle`, `min_off`), and K still inside `min_on_s` after a would-restore. Always 200 when authorized; `mode: "off"`, `gate: "boot"`, and held gates are valid answers (no 503/504). Top-level keys, in order: `schema_version`, `mode`, `config_error`, `table_n`, `gate`, `held_reason`, `dryrun`, `as_of`, `active_n`, `settle_s`, `restore_cooldown_s`, `clear_hold_s`, `max_gap_s`, `last_shed_age_s`, `last_restore_age_s`, `next_restore_k`, `restore_blockers`, `restore_ready`, `min_on_blocked`, `active`. The getter takes one `mc._lock` around `_loadshed_engine()` and copies engine/trigger scalars with zero awaits inside; shaping runs after release. Zero engine ticks, nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.136.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 74 -> 75.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, Home Assistant, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_loadshed_active.py` (AST single-lock first, ordered keys, behavioral matrix LA1..LA18, invariants P1..P10, auth/405, read-only non-mutation including gate-held frozen sets, sibling-route invariance, OpenAPI/version/README, frozen pins, mutant kills M1..M24, JSON fixtures). Version pins 0.135.0 -> 0.136.0; path count 74 -> 75.

## v1.140 — GET /telemetry/sabretooth/link-health/sessions (0.137.0)

Authed, read-only Sabretooth completed online sessions: `GET /telemetry/sabretooth/link-health/sessions?window_s&limit`. `window_s` default 86400, range 60-86400; `limit` default 200, range 1-500; out of range or non-integer is 422 with no clamp. The body lists completed sessions from the in-memory `tracker.sessions` deque (not a ring rebuild), newest first, with `seq`, start/end wall times derived from one `(now_mono, now_wall)` pair, `duration_s`, and `ended_age_s`. `summary` is computed over all in-window sessions and matches `/telemetry/sabretooth/link-health` `windows["24h"]["sessions"]` at `window_s=86400`. `open_session` reports a counted online session still in progress, or `null`. Always 200 when authorized; cold start, baseline-only, and stale link are valid answers (no 503/504). Top-level keys, in order: `schema_version`, `source`, `topic`, `as_of`, `as_of_t`, `state`, `stale_reason`, `window_s`, `limit`, `covered_s`, `complete`, `total_sessions`, `returned`, `truncated`, `order`, `summary`, `open_session`, `counter`, `api_mqtt`, `sessions`. The getter takes one `mc._lock` and copies `sessions` element by element plus `_session_start` and one clock pair with zero awaits inside; shaping runs after release. Zero `snapshot()`/`_prune()`, nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.137.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 75 -> 76.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_link_health_sessions.py` (AST single-lock first, ordered keys, behavioral matrix LHS1..LHS20, invariants P1..P10, auth/405, read-only non-mutation including unpruned expired sessions, sibling-route invariance, OpenAPI/version/README, frozen pins, mutant kills M1..M28, JSON fixtures). Version pins 0.136.0 -> 0.137.0; path count 75 -> 76.

## v1.143 — GET /loadshed/dryrun/trigger (0.138.0)

Authed, read-only load-shed DRY-RUN trigger progress and flap-cap window: `GET /loadshed/dryrun/trigger`. No query parameters (a stray query string is ignored; no 422). The body reports how far an active `>= WARN_W` run has progressed toward `HOLD_S`, how far an active `< CLEAR_W` run has progressed toward `CLEAR_HOLD_S`, and how many flap-cap slots are used out of `MAX_SHEDS_PER_HOUR`, including when the oldest counted would-shed leaves the rolling `FLAP_WINDOW_S` window (`next_slot_free_in_s` and wall-clock `next_slot_free_at`). Always 200 when authorized; `mode: "off"`, `gate: "boot"`, and a broken sample gap are valid answers (no 503/504). Top-level keys, in order: `schema_version`, `mode`, `config_error`, `table_n`, `gate`, `held_reason`, `dryrun`, `as_of`, `warn_w`, `clear_w`, `hold_s`, `clear_hold_s`, `max_gap_s`, `last_w`, `last_sample_age_s`, `sample_gap_broken`, `raised`, `warn_run`, `clear_run`, `flap`. The getter takes exactly one `mc._lock` (`app/mqtt_cache.py:185`) around `_loadshed_engine()` and copies trigger scalars plus `shed_times` element by element with zero awaits inside; shaping runs after release. The power-sample writer is synchronous and does not take `_lock`; it is safe because it runs on the single event loop with no await between the read and the write. Zero prune on read, zero engine ticks, nothing is written, no MQTT change. The no-publish greps are `.github/workflows/ci.yml:31-49`. Served version is 0.138.0. `pyproject.toml` stays 0.11.0. OpenAPI paths 76 -> 77.

Mystique (ESP-01 + Countis E03), Sabretooth relays, Mosquitto, and Apocalypse stay untouched; the only write route `POST /control/sabretooth/relays/{rid}` stays unused.

- **Tests:** `tests/test_loadshed_trigger.py` (AST single-lock first, ordered keys, behavioral matrix LTG1..LTG20, invariants P1..P10, auth/405, read-only non-mutation including unpruned expired flap entries, sibling-route invariance, OpenAPI/version/README, frozen pins, mutant kills M1..M28, JSON fixtures). Version pins 0.137.0 -> 0.138.0; path count 76 -> 77.
