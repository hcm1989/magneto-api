# magneto-api

QE CyberHome **FastAPI gateway** on Magneto (Raspberry Pi).

Architecture lock: [`asteroid-m@ceabf2b`](https://github.com/hcm1989/asteroid-m/blob/ceabf2b/contracts/architecture.md) — Next.js / Tauri → **FastAPI only** → HA + MQTT. Clients never talk to Mosquitto, HA, or ESPs directly.

## Endpoints

| Method | Path | Auth | Behavior |
| --- | --- | --- | --- |
| `GET` | `/health` | none | `200` `{"status":"ok"}` |
| `GET` | `/telemetry/mystique/power` | Bearer | MQTT `qe/asteroid-m/mystique/power_w` → `{"power_w": N}` |
| `GET` | `/telemetry/mystique/voltage` | Bearer | MQTT `qe/asteroid-m/mystique/voltage_v` (@`asteroid-m@08b1675`) → `{"voltage_v": N}` |
| `GET` | `/telemetry/mystique/current` | Bearer | MQTT `qe/asteroid-m/mystique/current_a` (@`08b1675`) → `{"current_a": N}` |
| `GET` | `/telemetry/mystique/frequency` | Bearer | MQTT `qe/asteroid-m/mystique/frequency_hz` (@`08b1675`) → `{"frequency_hz": N}` |
| `GET` | `/telemetry/mystique/energy` | Bearer | MQTT `qe/asteroid-m/mystique/energy_wh` (@`08b1675`, scale `d54092c`) → `{"energy_kwh": N, "energy_wh": N}` |
| `GET` | `/telemetry/sabretooth/status` | Bearer | MQTT `qe/asteroid-m/sabretooth/status` (@`3141b0b`) → `{"status":"online"\|"offline"}` |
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

v0.50: the six periodic routes (Mystique power / voltage / current / frequency / energy, Sabretooth DHT) return `504` when their last live value is older than `MAGNETO_STALE_TTL_S` (default 30 s) or is retained-only since (re)connect — see the v0.50 section.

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

- **Covered (6):** `/telemetry/mystique/{power,voltage,current,frequency,energy}` and `/telemetry/sabretooth/dht`. Their leaves are published every ~10 s unconditionally: contract `asteroid-m@44702c4` `contracts/mqtt.md` L41 / L53 (Mystique "Cadence ~10s") and L71 (DHT "poll ~10 s"); firmware `mystique@b015ae7` `src/modbus_power.cpp` L9 `kPollMs = 10000`, `sabretooth@56c4e62` `src/box_io.cpp` L16 `kDhtPollMs = 10000`. DHT uses the **older** of temperature / humidity.
- **Exempt (26) + `/health`, unchanged:** the 24 Sentinel routes publish on change only plus a snapshot on (re)connect (`sabretooth@56c4e62` `src/sentinel.cpp` L102–L105, L184–L204, L245), so an old value can be legitimately current. Sabretooth status and Apocalypse status are birth + LWT leaves: `offline` is authoritative and `online` stays true until the LWT fires.
- **TTL:** env `MAGNETO_STALE_TTL_S` in seconds, default `30` (3× the 10 s cadence). `0` or less disables staleness (v0.41 behaviour); an invalid or non-finite value falls back to `30`. One shared TTL.
- **Clock:** `time.monotonic()` (the Pi has no RTC; immune to NTP jumps). A topic is stamped only on a **live** delivery (`message.retain` false) of a **valid** payload; bad payloads are still ignored and do not stamp.
- **Retained messages:** MQTT 3.1.1 retained messages carry no timestamp. The API connects with aiomqtt defaults (MQTT 3.1.1, clean session), so after every API restart or reconnect the broker redelivers each retained value with the retain flag set. Those deliveries update the value but **never** the timestamp, so the age is unknown until the publisher's next live message (≤ ~10 s if it is alive). During a broker / link outage the cache is still kept, and covered values age out.
- **Response:** auth first (`401` / `500` unchanged); empty cache still `503` `no <leaf> yet`; stale → **`504`**.

| State (covered route) | Response |
| --- | --- |
| nothing received since start | `503` `{"detail":"no power_w yet"}` (unchanged) |
| retained value only since (re)start / reconnect | `504` `{"detail":"power_w stale: retained value, age unknown (ttl 30 s)"}` |
| last live update ≤ TTL | `200` (unchanged body) |
| last live update > TTL (publisher off, meter / sensor read fails, broker or link down) | `504` `{"detail":"power_w stale: last update 47 s ago (ttl 30 s)"}` |
| `MAGNETO_STALE_TTL_S=0` | v0.41 behaviour |

Leaf names in the detail: `power_w`, `voltage_v`, `current_a`, `frequency_hz`, `energy_wh`, `dht`. The age is rounded to whole seconds.

Unchanged clients render the 504 as a red error (they do not read the body): web v0.48 @ `2661d3d` → `power HTTP 504`, `mystique voltage HTTP 504`, `mystique current HTTP 504`, `mystique frequency HTTP 504`, `mystique energy HTTP 504`, `dht HTTP 504`; desktop v0.49 @ `711aa4d` → `power HTTP 504 Gateway Timeout`, `mystique voltage HTTP 504`, `mystique current HTTP 504`, `mystique frequency HTTP 504`, `mystique energy HTTP 504`, `dht HTTP 504 Gateway Timeout`.

- Expected: right after every API restart / reconnect the six covered cards are `504` "age unknown" for up to one publish cycle (~10 s). Single failed Countis registers (`skip current_a` / `skip energy_wh`) or DHT11 read failures now surface as stale after 30 s.
- Limits: relies on the broker setting the retain flag only for new-subscription deliveries (MQTT 3.1.1 §3.3.1.3). The TTL measures when the API received the value, not when the meter / sensor read it. No MQTT 5 message expiry (publishers are MQTT 3.1.1).

## Deploy (Helder only — bots do not apply)

On Magneto (`192.168.68.109`):

```bash
cd /opt/magneto-api   # or clone/update
git pull
.venv/bin/pip install -r requirements.txt
sudo systemctl restart magneto-api
```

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
curl -sS $B/openapi.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'   # 0.29.0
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
curl -sS $B/openapi.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["version"])'   # 0.32.0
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
curl -sS $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.35.0 23 22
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
curl -sS $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.50.0 33 32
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
curl -sS $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.41.0 33 32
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
curl -sS $B/openapi.json | python3 -c 'import json,sys;d=json.load(sys.stdin);p=d["paths"];print(d["info"]["version"],len(p),sum(k.startswith("/telemetry/") for k in p))'   # 0.38.0 27 26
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
