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
| `GET` | `/telemetry/apocalypse/status` | Bearer | MQTT `qe/apocalypse/status` (@`asteroid-m@6eed42b`) → `{"status":"online"\|"offline"}` |

- Bind: **192.168.68.109:8000**
- Auth: static `MAGNETO_API_TOKEN` (env on Pi; never commit)
- MQTT: subscribe + cache retained leaves. **No new topics.**
- Process: **systemd** (`deploy/magneto-api.service`)

If a telemetry cache is empty: `503`.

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

## Out of scope (v0.26)

Web / desktop, new MQTT topics, writes / commands, HA changes, Mystique firmware, NaN/inf guard, bot restart / install on Pi.

## Out of scope (v0.23)

Web / desktop (Next/Tauri UI), new MQTT topics (no other `qe/apocalypse/` leaves), any Apocalypse publisher change, writes / commands / `/set`, OpenClaw / Frigate / Ollama, kubectl / helm, bot apply on Pi.

## Out of scope (v0.19)

Other Sentinel leaves (d1–d9, kb, k1–k9, id1), HA YAML, firmware, Next/Tauri UI, desktop, Apocalypse, new MQTT topics, `/set`, kubectl, bot apply on Pi.
