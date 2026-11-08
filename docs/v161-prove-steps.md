# v1.61 prove steps — `GET /telemetry/mystique/power/stats` (frozen)

Helder only. One paste per fenced block. Each block already contains the common header. Do not `exit` the shell. A failing block prints `STOP` and leaves no PASS marker; paste the next block only after the previous one succeeded.

Fail-closed: the body of every block is a `( set -euo pipefail; ... )` subshell. The PASS marker is created only as the last command of that subshell. A failing check is its own command, or `false` in an `if` body. A check is never followed by an `echo` that would make the pipeline succeed.

Do not delete files; move them aside. Do not run git against `/opt/magneto-api`. Restart `magneto-api` only. Never restart or reconfigure Mosquitto. Copy target is `cyberhome@192.168.68.109`.

LF blob ids (hardcoded from the approved PR head; `git rev-parse $PIN_NEW:app/<file>`). Live files are compared only after `tr -d '\r'`. Raw hashes of CRLF copies are not compared to these ids.

| File | BEFORE `0745c4f7` (CR-stripped) | AFTER (this head, LF) |
|---|---|---|
| `app/main.py` | `898c0731e0862fd0e05841d5f9da3736b39ec90b` | `8d7af3afa7a28fa076522aac86453173e89b4493` |
| `app/mqtt_cache.py` | `653b31e32805df910e92eb3a77a8cdc6723fc1ad` | `c8c2ebb854e13ac147994e201e984b5176c2b84e` |
| `app/power_stats.py` | absent | `6bb2930ad73f58e73db3c9b66d09430850e75ed0` |

Before any block, in that shell, set `PIN_NEW` to the 40-character lowercase sha of the approved PR head, and set `STAMP` to a new value made of letters, digits, `_`, or `-`.

`PIN_NEW` must be the commit that contains these AFTER ids. A different commit fails [W] before `scp`.

Marker chain: [W] writes `~/v161-PASS-W` on the Pi → [P0] → [B] → [D] → [R] → [P1]. [RB] does not require the [D] or [R] markers. It needs `~/v161-ROLLBACK.txt` from [B] and the [P0] timestamp files.

## [W] laptop

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! printf '%s\n' "$PIN_NEW" | grep -Eq '^[0-9a-f]{40}$'; then echo STOP; false; fi
    if ! printf '%s\n' "$STAMP" | grep -Eq '^[A-Za-z0-9_-]+$'; then echo STOP; false; fi
    [ "$(git rev-parse "$PIN_NEW:app/main.py")" = "$MAIN_AFTER" ]
    [ "$(git rev-parse "$PIN_NEW:app/mqtt_cache.py")" = "$CACHE_AFTER" ]
    [ "$(git rev-parse "$PIN_NEW:app/power_stats.py")" = "$STATS_AFTER" ]
    STAGE="$HOME/v161/stage-$STAMP"
    if [ -e "$STAGE" ]; then echo STOP; false; fi
    mkdir -p "$STAGE/app"
    git show "$PIN_NEW:app/main.py" > "$STAGE/app/main.py"
    git show "$PIN_NEW:app/mqtt_cache.py" > "$STAGE/app/mqtt_cache.py"
    git show "$PIN_NEW:app/power_stats.py" > "$STAGE/app/power_stats.py"
    for spec in "app/main.py:$MAIN_AFTER" "app/mqtt_cache.py:$CACHE_AFTER" "app/power_stats.py:$STATS_AFTER"; do
      rel="${spec%%:*}"
      want="${spec#*:}"
      f="$STAGE/$rel"
      cr=$(tr -cd '\r' < "$f" | wc -c | tr -d '[:space:]')
      [ "$cr" = "0" ]
      [ "$(git hash-object -- "$f")" = "$want" ]
    done
    ssh cyberhome@192.168.68.109 "mkdir -p v161/stage-$STAMP"
    scp -r "$STAGE/." cyberhome@192.168.68.109:v161/stage-$STAMP/
    ssh cyberhome@192.168.68.109 "printf '%s\n' 'PIN_NEW=$PIN_NEW' 'STAMP=$STAMP' > \"\$HOME/v161-PASS-W\""
  )
fi
```

## [P0] Pi preflight

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    if [ ! -f "$HOME/v161-PASS-W" ]; then echo STOP; false; fi
    [ "$(sed -n 's/^STAMP=//p' "$HOME/v161-PASS-W")" = "$STAMP" ]
    [ "$(sed -n 's/^PIN_NEW=//p' "$HOME/v161-PASS-W")" = "$PIN_NEW" ]
    STAGE="$HOME/v161/stage-$STAMP"
    [ -f "$STAGE/app/main.py" ]
    [ -f "$STAGE/app/mqtt_cache.py" ]
    [ -f "$STAGE/app/power_stats.py" ]
    for spec in "app/main.py:$MAIN_AFTER" "app/mqtt_cache.py:$CACHE_AFTER" "app/power_stats.py:$STATS_AFTER"; do
      rel="${spec%%:*}"
      want="${spec#*:}"
      f="$STAGE/$rel"
      cr=$(tr -cd '\r' < "$f" | wc -c | tr -d '[:space:]')
      [ "$cr" = "0" ]
      [ "$(git hash-object -- "$f")" = "$want" ]
    done
    if [ -e /opt/magneto-api/app/power_stats.py ]; then echo STOP; false; fi
    [ "$(gid /opt/magneto-api/app/main.py)" = "$MAIN_BEFORE" ]
    [ "$(gid /opt/magneto-api/app/mqtt_cache.py)" = "$CACHE_BEFORE" ]
    MOS0=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto)
    API0=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api)
    [ -n "$MOS0" ]
    [ -n "$API0" ]
    printf '%s\n' "$MOS0" > "$HOME/v161-MOS0.txt"
    printf '%s\n' "$API0" > "$HOME/v161-API0.txt"
    [ -n "$(cat "$HOME/v161-MOS0.txt")" ]
    [ -n "$(cat "$HOME/v161-API0.txt")" ]
    : > "$HOME/v161-PASS-P0"
  )
fi
```

## [B] backup

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    if [ ! -f "$HOME/v161-PASS-P0" ]; then echo STOP; false; fi
    BK="/opt/magneto-api-aside/v161-$STAMP"
    if [ -e "$BK" ]; then echo STOP; false; fi
    sudo install -d "$BK"
    sudo cp -a /opt/magneto-api/app/main.py "$BK/main.py"
    sudo cp -a /opt/magneto-api/app/mqtt_cache.py "$BK/mqtt_cache.py"
    [ "$(gid "$BK/main.py")" = "$MAIN_BEFORE" ]
    [ "$(gid "$BK/mqtt_cache.py")" = "$CACHE_BEFORE" ]
    printf '%s\n' "BK=$BK" "STAMP=$STAMP" "MAIN_BEFORE=$MAIN_BEFORE" "CACHE_BEFORE=$CACHE_BEFORE" > "$HOME/v161-ROLLBACK.txt"
    : > "$HOME/v161-PASS-B"
  )
fi
```

## [D] install

Land the three files and check LF ids before any restart. If this block stops, paste [RB]. Do not restart yet.

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    if [ ! -f "$HOME/v161-PASS-B" ]; then echo STOP; false; fi
    STAGE="$HOME/v161/stage-$STAMP"
    sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/main.py" /opt/magneto-api/app/main.py
    sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/mqtt_cache.py" /opt/magneto-api/app/mqtt_cache.py
    sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/power_stats.py" /opt/magneto-api/app/power_stats.py
    [ "$(gid /opt/magneto-api/app/main.py)" = "$MAIN_AFTER" ]
    [ "$(gid /opt/magneto-api/app/mqtt_cache.py)" = "$CACHE_AFTER" ]
    [ "$(gid /opt/magneto-api/app/power_stats.py)" = "$STATS_AFTER" ]
    : > "$HOME/v161-PASS-D"
  )
fi
```

## [R] restart magneto-api only

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    if [ ! -f "$HOME/v161-PASS-D" ]; then echo STOP; false; fi
    API0=$(cat "$HOME/v161-API0.txt")
    MOS0=$(cat "$HOME/v161-MOS0.txt")
    [ -n "$API0" ]
    [ -n "$MOS0" ]
    sudo systemctl restart magneto-api
    st=""
    i=0
    while [ "$i" -lt 30 ]; do
      st=$(sudo systemctl show -p ActiveState --value magneto-api)
      if [ "$st" = "active" ]; then
        break
      fi
      i=$((i + 1))
      sleep 1
    done
    [ "$st" = "active" ]
    API1=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api)
    MOS1=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto)
    [ -n "$API1" ]
    [ "$API1" != "$API0" ]
    if [ "$MOS1" != "$MOS0" ]; then echo STOP; false; fi
    : > "$HOME/v161-PASS-R"
  )
fi
```

## [P1] new-only proof

Unauthenticated call first. The bearer is read inside `sudo` from `/etc/magneto-api.env`, rejected if empty, and passed to curl on stdin (`-H @-`). It is not placed on the curl command line. The sudo process prints only the HTTP status. `jq -e` then checks the body.

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
API=http://192.168.68.109:8000
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    if [ ! -f "$HOME/v161-PASS-R" ]; then echo STOP; false; fi
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$API/telemetry/mystique/power/stats")
    [ "$code" = "401" ]
    code=$(sudo bash -c 'set -euo pipefail; T=$(sed -n "s/^MAGNETO_API_TOKEN=//p" /etc/magneto-api.env | tr -d "\r\""); if [ -z "$T" ]; then echo "STOP token empty" >&2; false; fi; printf "Authorization: Bearer %s\n" "$T" | curl -s -o /tmp/v161-stats.json -w "%{http_code}" --max-time 5 -H @- "http://192.168.68.109:8000/telemetry/mystique/power/stats?window_s=600"')
    if [ "$code" = "200" ]; then
      sudo cat /tmp/v161-stats.json | jq -e '.schema_version==1 and (.samples|type=="number") and has("w") and has("last") and has("coverage") and has("api_mqtt")' >/dev/null
    elif [ "$code" = "503" ]; then
      sudo cat /tmp/v161-stats.json | jq -e '.detail=="no power_w history yet"' >/dev/null
    else
      echo STOP
      false
    fi
    ccode=$(sudo bash -c 'set -euo pipefail; T=$(sed -n "s/^MAGNETO_API_TOKEN=//p" /etc/magneto-api.env | tr -d "\r\""); if [ -z "$T" ]; then echo "STOP token empty" >&2; false; fi; printf "Authorization: Bearer %s\n" "$T" | curl -s -o /tmp/v161-continuity.json -w "%{http_code}" --max-time 5 -H @- "http://192.168.68.109:8000/telemetry/mystique/power/continuity?window_s=600"')
    if [ "$ccode" = "200" ]; then
      :
    elif [ "$ccode" = "503" ]; then
      :
    else
      echo STOP
      false
    fi
    : > "$HOME/v161-PASS-P1"
  )
fi
```

## [RB] rollback

Works after a partial install. Does not require [D] or [R] PASS markers. Needs `~/v161-ROLLBACK.txt` from [B], both backups still equal to the BEFORE ids, and the [P0] timestamp files. Stops with no restart if the live tree cannot be put back first. Then restarts `magneto-api` only. `/telemetry/mystique/power/stats` must be 404. Mosquitto's start time must still equal `MOS0`.

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
API=http://192.168.68.109:8000
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    sudo -v
    RB="$HOME/v161-ROLLBACK.txt"
    if [ ! -f "$RB" ]; then echo STOP; false; fi
    BK=$(sed -n 's/^BK=//p' "$RB")
    file_stamp=$(sed -n 's/^STAMP=//p' "$RB")
    file_main=$(sed -n 's/^MAIN_BEFORE=//p' "$RB")
    file_cache=$(sed -n 's/^CACHE_BEFORE=//p' "$RB")
    [ -n "$BK" ]
    [ -n "$file_stamp" ]
    [ -n "$file_main" ]
    [ -n "$file_cache" ]
    [ "$file_main" = "$MAIN_BEFORE" ]
    [ "$file_cache" = "$CACHE_BEFORE" ]
    [ "$(gid "$BK/main.py")" = "$MAIN_BEFORE" ]
    [ "$(gid "$BK/mqtt_cache.py")" = "$CACHE_BEFORE" ]
    if [ -e /opt/magneto-api/app/power_stats.py ]; then
      if [ -e "$BK/power_stats.py.new" ]; then echo STOP; false; fi
      sudo mv -n /opt/magneto-api/app/power_stats.py "$BK/power_stats.py.new"
    fi
    live_main=$(gid /opt/magneto-api/app/main.py)
    if [ "$live_main" != "$MAIN_BEFORE" ]; then
      if [ ! -e /opt/magneto-api/app/main.py ]; then echo STOP; false; fi
      bad="$BK/main.py.bad-$(date +%H%M%S)"
      if [ -e "$bad" ]; then echo STOP; false; fi
      sudo mv -n /opt/magneto-api/app/main.py "$bad"
      sudo install -o homeassistant -g homeassistant -m 0644 "$BK/main.py" /opt/magneto-api/app/main.py
    fi
    live_cache=$(gid /opt/magneto-api/app/mqtt_cache.py)
    if [ "$live_cache" != "$CACHE_BEFORE" ]; then
      if [ ! -e /opt/magneto-api/app/mqtt_cache.py ]; then echo STOP; false; fi
      bad="$BK/mqtt_cache.py.bad-$(date +%H%M%S)"
      if [ -e "$bad" ]; then echo STOP; false; fi
      sudo mv -n /opt/magneto-api/app/mqtt_cache.py "$bad"
      sudo install -o homeassistant -g homeassistant -m 0644 "$BK/mqtt_cache.py" /opt/magneto-api/app/mqtt_cache.py
    fi
    [ "$(gid /opt/magneto-api/app/main.py)" = "$MAIN_BEFORE" ]
    [ "$(gid /opt/magneto-api/app/mqtt_cache.py)" = "$CACHE_BEFORE" ]
    if [ -e /opt/magneto-api/app/power_stats.py ]; then echo STOP; false; fi
    [ -f "$HOME/v161-API0.txt" ]
    [ -f "$HOME/v161-MOS0.txt" ]
    API0=$(cat "$HOME/v161-API0.txt")
    MOS0=$(cat "$HOME/v161-MOS0.txt")
    [ -n "$API0" ]
    [ -n "$MOS0" ]
    sudo systemctl restart magneto-api
    st=""
    i=0
    while [ "$i" -lt 30 ]; do
      st=$(sudo systemctl show -p ActiveState --value magneto-api)
      if [ "$st" = "active" ]; then
        break
      fi
      i=$((i + 1))
      sleep 1
    done
    [ "$st" = "active" ]
    API1=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api)
    MOS1=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto)
    [ -n "$API1" ]
    [ "$API1" != "$API0" ]
    if [ "$MOS1" != "$MOS0" ]; then echo STOP; false; fi
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$API/telemetry/mystique/power/stats")
    [ "$code" = "404" ]
    : > "$HOME/v161-PASS-RB"
  )
fi
```
