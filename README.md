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

- Bind: **192.168.68.109:8000**
- Auth: static `MAGNETO_API_TOKEN` (env on Pi; never commit)
- MQTT: subscribe + cache retained leaves. **No new topics.**
- Process: **systemd** (`deploy/magneto-api.service`)

If a telemetry cache is empty: `503`.

v0.19 adds four Sentinel hello leaves only (door / manual / auto / cmd-230v). Keeps v0.16 status + DHT. Freeze context: `asteroid-m@44702c4` (+ architecture `ceabf2b`).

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

## Out of scope (v0.19)

Other Sentinel leaves (d1–d9, kb, k1–k9, id1), HA YAML, firmware, Next/Tauri UI, desktop, Apocalypse, new MQTT topics, `/set`, kubectl, bot apply on Pi.
