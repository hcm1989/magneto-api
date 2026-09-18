# magneto-api

QE CyberHome **FastAPI gateway** on Magneto (Raspberry Pi).

Architecture lock: [`asteroid-m@ceabf2b`](https://github.com/hcm1989/asteroid-m/blob/ceabf2b/contracts/architecture.md) — Next.js / Tauri → **FastAPI only** → HA + MQTT. Clients never talk to Mosquitto, HA, or ESPs directly.

## v0.11 hello

| Method | Path | Auth | Behavior |
| --- | --- | --- | --- |
| `GET` | `/health` | none | `200` `{"status":"ok"}` |
| `GET` | `/telemetry/mystique/power` | Bearer token | last retained MQTT `qe/asteroid-m/mystique/power_w` → `{"power_w": <number>}` |

- Bind: **192.168.68.109:8000**
- Auth: static `MAGNETO_API_TOKEN` (env on Pi; never commit)
- MQTT: subscribe + cache (broker retain fills on connect). No new leaves.
- Process: **systemd** (`deploy/magneto-api.service`)

If no `power_w` received yet: `503` `{"detail":"no power_w yet"}`.

## Deploy (Helder only — bots do not apply)

On Magneto (`192.168.68.109`):

```bash
sudo mkdir -p /opt/magneto-api
sudo git clone git@github.com:hcm1989/magneto-api.git /opt/magneto-api   # or copy release
cd /opt/magneto-api
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
sudo cp .env.example /etc/magneto-api.env   # fill MAGNETO_API_TOKEN + MQTT_* 
sudo cp deploy/magneto-api.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now magneto-api
```

Adjust `User=` in the unit if `homeassistant` is wrong for this Pi.

## Ready-when (Helder)

```bash
curl -sS http://192.168.68.109:8000/health
curl -sS -H "Authorization: Bearer $MAGNETO_API_TOKEN" \
  http://192.168.68.109:8000/telemetry/mystique/power
mosquitto_sub -h 192.168.68.109 -t 'qe/asteroid-m/mystique/power_w' -C 1 -W 5
```

Telemetry number should match MQTT (same retained reading).

## Out of scope (v0.11)

Next.js, Tauri, OpenClaw/Apocalypse, new MQTT topics, kubectl, HA package changes, system-version promote.
