# magneto-api

QE CyberHome **FastAPI gateway** on Magneto (Raspberry Pi).

Architecture lock: [`asteroid-m@ceabf2b`](https://github.com/hcm1989/asteroid-m/blob/ceabf2b/contracts/architecture.md) — Next.js / Tauri → **FastAPI only** → HA + MQTT. Clients never talk to Mosquitto, HA, or ESPs directly.

## Endpoints

| Method | Path | Auth | Behavior |
| --- | --- | --- | --- |
| `GET` | `/health` | none | `200` `{"status":"ok"}` |
| `GET` | `/telemetry/mystique/power` | Bearer | MQTT `qe/asteroid-m/mystique/power_w` → `{"power_w": N}` |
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

## Out of scope (v0.23)

Web / desktop (Next/Tauri UI), new MQTT topics (no other `qe/apocalypse/` leaves), any Apocalypse publisher change, writes / commands / `/set`, OpenClaw / Frigate / Ollama, kubectl / helm, bot apply on Pi.

## Out of scope (v0.19)

Other Sentinel leaves (d1–d9, kb, k1–k9, id1), HA YAML, firmware, Next/Tauri UI, desktop, Apocalypse, new MQTT topics, `/set`, kubectl, bot apply on Pi.
