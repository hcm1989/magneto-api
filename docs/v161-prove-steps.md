# v1.61 prove steps — `GET /telemetry/mystique/power/stats` (frozen)

Helder only. One paste per fenced block. Each block already contains its header. Do not `exit` the shell. A failing check prints `STOP`.

Fail-closed: the work runs in `( set -euo pipefail; ... )`. A failing check is not followed by an `echo` that would make the check succeed.

Do not delete files; move them aside. Do not run git against `/opt/magneto-api`. Restart `magneto-api` only. Never restart or reconfigure Mosquitto. Copy target is `cyberhome@192.168.68.109`.

LF blob ids (hardcoded). Live files are compared only after `tr -d '\r'`. Raw hashes of CRLF copies are not compared to these ids.

| File | BEFORE `0745c4f7` (CR-stripped) | AFTER (approved head, LF) |
|---|---|---|
| `app/main.py` | `898c0731e0862fd0e05841d5f9da3736b39ec90b` | `8d7af3afa7a28fa076522aac86453173e89b4493` |
| `app/mqtt_cache.py` | `653b31e32805df910e92eb3a77a8cdc6723fc1ad` | `c8c2ebb854e13ac147994e201e984b5176c2b84e` |
| `app/power_stats.py` | absent | `6bb2930ad73f58e73db3c9b66d09430850e75ed0` |

Before any block, in that shell, set `PIN_NEW` to the 40-character lowercase sha of the approved PR head, and set `STAMP` to a new value made of letters, digits, `_`, or `-`.

[W] proves only the three app blobs at that exact head (`git rev-parse "$PIN_NEW:app/<file>"`) and hands over only those paths (`git show "$PIN_NEW:app/<file>"`). It does not stage the rest of the commit. [W] stops before `scp` unless those three blobs are the AFTER ids above. A stage directory that already exists is a repeat and is rejected; pick a new `STAMP`.

PASS files under `$HOME/v161/run-$STAMP/` are notes for the operator. [R] and [P1] do not read them. Immediately before restart, [R] re-checks this run's `ROLLBACK.txt` (stamp, pin, backups equal to the BEFORE ids), the three live files equal to the AFTER ids, and Mosquitto's start time equal to the captured `MOS0`. [P1] re-checks that `magneto-api` is active and its start time is newer than the `API0` recorded for this stamp and pin. A later phase cannot authorize [R] by clearing an earlier failure: [B] and [D] publish `BLOCKED` before any other move and refuse to replace one that is already there, and [R]/[P1] also refuse a leftover `.BLOCKED.*` from a publication that did not land. [RB] does not read `BLOCKED` or the PASS files. `BK` must be `/opt/magneto-api-aside/v161-$STAMP`. The check is `docs/sim/v161-marker-chain.sh`.

Chain: [W] → [P0] → [B] → [D] → [R] → [P1].

## [W] laptop

```bash
# v1.61 header — prove the three app blobs at PIN_NEW, then hand over those paths only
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
    if ! main_blob=$(git rev-parse "$PIN_NEW:app/main.py"); then echo STOP; false; fi
    if ! cache_blob=$(git rev-parse "$PIN_NEW:app/mqtt_cache.py"); then echo STOP; false; fi
    if ! stats_blob=$(git rev-parse "$PIN_NEW:app/power_stats.py"); then echo STOP; false; fi
    if [ "$main_blob" != "$MAIN_AFTER" ]; then echo STOP; false; fi
    if [ "$cache_blob" != "$CACHE_AFTER" ]; then echo STOP; false; fi
    if [ "$stats_blob" != "$STATS_AFTER" ]; then echo STOP; false; fi
    STAGE="$HOME/v161/stage-$STAMP"
    if [ -e "$STAGE" ]; then echo STOP; false; fi
    if ! mkdir -p "$STAGE/app"; then echo STOP; false; fi
    if ! git show "$PIN_NEW:app/main.py" > "$STAGE/app/main.py"; then echo STOP; false; fi
    if ! git show "$PIN_NEW:app/mqtt_cache.py" > "$STAGE/app/mqtt_cache.py"; then echo STOP; false; fi
    if ! git show "$PIN_NEW:app/power_stats.py" > "$STAGE/app/power_stats.py"; then echo STOP; false; fi
    for spec in "app/main.py:$MAIN_AFTER" "app/mqtt_cache.py:$CACHE_AFTER" "app/power_stats.py:$STATS_AFTER"; do
      rel="${spec%%:*}"
      want="${spec#*:}"
      f="$STAGE/$rel"
      cr=$(tr -cd '\r' < "$f" | wc -c | tr -d '[:space:]')
      if [ "$cr" != "0" ]; then echo STOP; false; fi
      if ! got=$(git hash-object -- "$f"); then echo STOP; false; fi
      if [ "$got" != "$want" ]; then echo STOP; false; fi
    done
    if ! ssh cyberhome@192.168.68.109 "mkdir -p \"\$HOME/v161/run-$STAMP\" \"\$HOME/v161/stage-$STAMP\""; then echo STOP; false; fi
    if ! scp -r "$STAGE/." cyberhome@192.168.68.109:v161/stage-$STAMP/; then echo STOP; false; fi
    if ! ssh cyberhome@192.168.68.109 "printf '%s\n' 'STAMP=$STAMP' 'PIN_NEW=$PIN_NEW' 'PHASE=W' > \"\$HOME/v161/run-$STAMP/PASS-W\""; then echo STOP; false; fi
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
    if ! printf '%s\n' "$PIN_NEW" | grep -Eq '^[0-9a-f]{40}$'; then echo STOP; false; fi
    if ! printf '%s\n' "$STAMP" | grep -Eq '^[A-Za-z0-9_-]+$'; then echo STOP; false; fi
    if ! sudo -v; then echo STOP; false; fi
    STAGE="$HOME/v161/stage-$STAMP"
    if [ ! -f "$STAGE/app/main.py" ]; then echo STOP; false; fi
    if [ ! -f "$STAGE/app/mqtt_cache.py" ]; then echo STOP; false; fi
    if [ ! -f "$STAGE/app/power_stats.py" ]; then echo STOP; false; fi
    for spec in "app/main.py:$MAIN_AFTER" "app/mqtt_cache.py:$CACHE_AFTER" "app/power_stats.py:$STATS_AFTER"; do
      rel="${spec%%:*}"
      want="${spec#*:}"
      f="$STAGE/$rel"
      cr=$(tr -cd '\r' < "$f" | wc -c | tr -d '[:space:]')
      if [ "$cr" != "0" ]; then echo STOP; false; fi
      if ! got=$(git hash-object -- "$f"); then echo STOP; false; fi
      if [ "$got" != "$want" ]; then echo STOP; false; fi
    done
    if [ -e /opt/magneto-api/app/power_stats.py ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/main.py ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/mqtt_cache.py ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/main.py); then echo STOP; false; fi
    if [ "$got" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/mqtt_cache.py); then echo STOP; false; fi
    if [ "$got" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    if ! MOS0=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto); then echo STOP; false; fi
    if ! API0=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api); then echo STOP; false; fi
    if [ -z "$MOS0" ]; then echo STOP; false; fi
    if [ -z "$API0" ]; then echo STOP; false; fi
    if ! mkdir -p "$HOME/v161/run-$STAMP"; then echo STOP; false; fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "MOS0=$MOS0" "API0=$API0" > "$HOME/v161/run-$STAMP/TIMES.txt"
    if [ "$(sed -n 's/^STAMP=//p' "$HOME/v161/run-$STAMP/TIMES.txt")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$HOME/v161/run-$STAMP/TIMES.txt")" != "$PIN_NEW" ]; then echo STOP; false; fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "PHASE=P0" > "$HOME/v161/run-$STAMP/PASS-P0"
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
open_attempt() {
  dir="$HOME/v161/run-$STAMP"
  if ! mkdir -p "$dir"; then echo STOP; false; fi
  if [ -f "$dir/BLOCKED" ]; then echo STOP; false; fi
  for frag in "$dir"/.BLOCKED.*; do
    if [ -e "$frag" ]; then echo STOP; false; fi
  done
  tmp="$dir/.BLOCKED.$$"
  if ! printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" > "$tmp"; then echo STOP; false; fi
  if ! mv -f -- "$tmp" "$dir/BLOCKED"; then echo STOP; false; fi
  for phase in B D; do
    mark="$dir/PASS-$phase"
    if [ -e "$mark" ]; then
      dest="$mark.aside-$(date +%Y%m%d%H%M%S%N)"
      if [ -e "$dest" ]; then echo STOP; false; fi
      if ! mv -n -- "$mark" "$dest"; then echo STOP; false; fi
    fi
  done
}
close_attempt() {
  b="$HOME/v161/run-$STAMP/BLOCKED"
  if [ -f "$b" ]; then
    dest="$b.cleared-$(date +%Y%m%d%H%M%S%N)"
    if [ -e "$dest" ]; then echo STOP; false; fi
    if ! mv -n -- "$b" "$dest"; then echo STOP; false; fi
  fi
}
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! sudo -v; then echo STOP; false; fi
    if [ ! -f "$HOME/v161/run-$STAMP/PASS-P0" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$HOME/v161/run-$STAMP/PASS-P0")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$HOME/v161/run-$STAMP/PASS-P0")" != "$PIN_NEW" ]; then echo STOP; false; fi
    open_attempt
    BK="/opt/magneto-api-aside/v161-$STAMP"
    if [ -e "$BK" ]; then echo STOP; false; fi
    if ! sudo install -d "$BK"; then echo STOP; false; fi
    if ! sudo cp -a /opt/magneto-api/app/main.py "$BK/main.py"; then echo STOP; false; fi
    if ! sudo cp -a /opt/magneto-api/app/mqtt_cache.py "$BK/mqtt_cache.py"; then echo STOP; false; fi
    if [ ! -f "$BK/main.py" ]; then echo STOP; false; fi
    if [ ! -f "$BK/mqtt_cache.py" ]; then echo STOP; false; fi
    if ! got=$(gid "$BK/main.py"); then echo STOP; false; fi
    if [ "$got" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if ! got=$(gid "$BK/mqtt_cache.py"); then echo STOP; false; fi
    if [ "$got" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    printf '%s\n' "BK=$BK" "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "MAIN_BEFORE=$MAIN_BEFORE" "CACHE_BEFORE=$CACHE_BEFORE" > "$HOME/v161/run-$STAMP/ROLLBACK.txt"
    if [ "$(sed -n 's/^STAMP=//p' "$HOME/v161/run-$STAMP/ROLLBACK.txt")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$HOME/v161/run-$STAMP/ROLLBACK.txt")" != "$PIN_NEW" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^BK=//p' "$HOME/v161/run-$STAMP/ROLLBACK.txt")" != "$BK" ]; then echo STOP; false; fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "PHASE=B" > "$HOME/v161/run-$STAMP/PASS-B"
    close_attempt
  )
fi
```

## [D] install

Land the three files and record the current API start time as `API0`. Do not restart here. [D] does not replace a `BLOCKED` left by [B].

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
open_attempt() {
  dir="$HOME/v161/run-$STAMP"
  if ! mkdir -p "$dir"; then echo STOP; false; fi
  if [ -f "$dir/BLOCKED" ]; then echo STOP; false; fi
  for frag in "$dir"/.BLOCKED.*; do
    if [ -e "$frag" ]; then echo STOP; false; fi
  done
  tmp="$dir/.BLOCKED.$$"
  if ! printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" > "$tmp"; then echo STOP; false; fi
  if ! mv -f -- "$tmp" "$dir/BLOCKED"; then echo STOP; false; fi
}
close_attempt() {
  b="$HOME/v161/run-$STAMP/BLOCKED"
  if [ -f "$b" ]; then
    dest="$b.cleared-$(date +%Y%m%d%H%M%S%N)"
    if [ -e "$dest" ]; then echo STOP; false; fi
    if ! mv -n -- "$b" "$dest"; then echo STOP; false; fi
  fi
}
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! sudo -v; then echo STOP; false; fi
    open_attempt
    if [ ! -f "$HOME/v161/run-$STAMP/PASS-B" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$HOME/v161/run-$STAMP/PASS-B")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$HOME/v161/run-$STAMP/PASS-B")" != "$PIN_NEW" ]; then echo STOP; false; fi
    STAGE="$HOME/v161/stage-$STAMP"
    if ! sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/main.py" /opt/magneto-api/app/main.py; then echo STOP; false; fi
    if ! sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/mqtt_cache.py" /opt/magneto-api/app/mqtt_cache.py; then echo STOP; false; fi
    if ! sudo install -o homeassistant -g homeassistant -m 0644 "$STAGE/app/power_stats.py" /opt/magneto-api/app/power_stats.py; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/main.py); then echo STOP; false; fi
    if [ "$got" != "$MAIN_AFTER" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/mqtt_cache.py); then echo STOP; false; fi
    if [ "$got" != "$CACHE_AFTER" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/power_stats.py); then echo STOP; false; fi
    if [ "$got" != "$STATS_AFTER" ]; then echo STOP; false; fi
    tf="$HOME/v161/run-$STAMP/TIMES.txt"
    if [ ! -f "$tf" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$tf")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$tf")" != "$PIN_NEW" ]; then echo STOP; false; fi
    if ! api_now=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api); then echo STOP; false; fi
    if [ -z "$api_now" ]; then echo STOP; false; fi
    tmp="$tf.new.$$"
    while IFS= read -r line; do
      case "$line" in
        API0=*) printf 'API0=%s\n' "$api_now" ;;
        *) printf '%s\n' "$line" ;;
      esac
    done < "$tf" > "$tmp"
    if ! mv -f -- "$tmp" "$tf"; then echo STOP; false; fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "PHASE=D" > "$HOME/v161/run-$STAMP/PASS-D"
    close_attempt
  )
fi
```

## [R] restart magneto-api only

[R] does not read PASS files and does not publish `BLOCKED`. It re-checks the rollback, the live AFTER blobs, and Mosquitto, then restarts.

```bash
# v1.61 header
umask 022
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
CACHE_AFTER=c8c2ebb854e13ac147994e201e984b5176c2b84e
STATS_AFTER=6bb2930ad73f58e73db3c9b66d09430850e75ed0
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
refuse_if_blocked() {
  dir="$HOME/v161/run-$STAMP"
  if [ -f "$dir/BLOCKED" ]; then echo STOP; false; fi
  for frag in "$dir"/.BLOCKED.*; do
    if [ -e "$frag" ]; then echo STOP; false; fi
  done
}
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! sudo -v; then echo STOP; false; fi
    refuse_if_blocked
    rb="$HOME/v161/run-$STAMP/ROLLBACK.txt"
    if [ ! -f "$rb" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$rb")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$rb")" != "$PIN_NEW" ]; then echo STOP; false; fi
    bk=$(sed -n 's/^BK=//p' "$rb")
    if [ "$bk" != "/opt/magneto-api-aside/v161-$STAMP" ]; then echo STOP; false; fi
    if [ ! -f "$bk/main.py" ]; then echo STOP; false; fi
    if [ ! -f "$bk/mqtt_cache.py" ]; then echo STOP; false; fi
    if ! got=$(gid "$bk/main.py"); then echo STOP; false; fi
    if [ "$got" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if ! got=$(gid "$bk/mqtt_cache.py"); then echo STOP; false; fi
    if [ "$got" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/main.py ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/mqtt_cache.py ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/power_stats.py ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/main.py); then echo STOP; false; fi
    if [ "$got" != "$MAIN_AFTER" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/mqtt_cache.py); then echo STOP; false; fi
    if [ "$got" != "$CACHE_AFTER" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/power_stats.py); then echo STOP; false; fi
    if [ "$got" != "$STATS_AFTER" ]; then echo STOP; false; fi
    tf="$HOME/v161/run-$STAMP/TIMES.txt"
    if [ ! -f "$tf" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$tf")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$tf")" != "$PIN_NEW" ]; then echo STOP; false; fi
    MOS0=$(sed -n 's/^MOS0=//p' "$tf")
    API0=$(sed -n 's/^API0=//p' "$tf")
    if [ -z "$MOS0" ]; then echo STOP; false; fi
    if [ -z "$API0" ]; then echo STOP; false; fi
    if ! mos=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto); then echo STOP; false; fi
    if [ "$mos" != "$MOS0" ]; then echo STOP; false; fi
    if ! sudo systemctl restart magneto-api; then echo STOP; false; fi
    st=""
    i=0
    while [ "$i" -lt 30 ]; do
      if ! st=$(sudo systemctl show -p ActiveState --value magneto-api); then echo STOP; false; fi
      if [ "$st" = "active" ]; then
        break
      fi
      i=$((i + 1))
      sleep 1
    done
    if [ "$st" != "active" ]; then echo STOP; false; fi
    if ! API1=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api); then echo STOP; false; fi
    if ! MOS1=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto); then echo STOP; false; fi
    if [ -z "$API1" ]; then echo STOP; false; fi
    if ! api0_s=$(date -d "$API0" +%s); then echo STOP; false; fi
    if ! api1_s=$(date -d "$API1" +%s); then echo STOP; false; fi
    if [ "$api1_s" -le "$api0_s" ]; then echo STOP; false; fi
    if [ "$MOS1" != "$MOS0" ]; then echo STOP; false; fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "PHASE=R" > "$HOME/v161/run-$STAMP/PASS-R"
  )
fi
```

## [P1] new-only proof

[P1] does not read PASS files. It re-checks that `magneto-api` is active and that its start time is newer than the recorded `API0`. The bearer is read inside `sudo` from `/etc/magneto-api.env`, rejected if empty, and passed to curl on stdin (`-H @-`).

```bash
# v1.61 header
umask 022
API=http://192.168.68.109:8000
refuse_if_blocked() {
  dir="$HOME/v161/run-$STAMP"
  if [ -f "$dir/BLOCKED" ]; then echo STOP; false; fi
  for frag in "$dir"/.BLOCKED.*; do
    if [ -e "$frag" ]; then echo STOP; false; fi
  done
}
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! sudo -v; then echo STOP; false; fi
    refuse_if_blocked
    tf="$HOME/v161/run-$STAMP/TIMES.txt"
    if [ ! -f "$tf" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^STAMP=//p' "$tf")" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$(sed -n 's/^PIN_NEW=//p' "$tf")" != "$PIN_NEW" ]; then echo STOP; false; fi
    API0=$(sed -n 's/^API0=//p' "$tf")
    if [ -z "$API0" ]; then echo STOP; false; fi
    if ! st=$(sudo systemctl show -p ActiveState --value magneto-api); then echo STOP; false; fi
    if [ "$st" != "active" ]; then echo STOP; false; fi
    if ! API1=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api); then echo STOP; false; fi
    if [ -z "$API1" ]; then echo STOP; false; fi
    if ! api0_s=$(date -d "$API0" +%s); then echo STOP; false; fi
    if ! api1_s=$(date -d "$API1" +%s); then echo STOP; false; fi
    if [ "$api1_s" -le "$api0_s" ]; then echo STOP; false; fi
    if ! code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$API/telemetry/mystique/power/stats"); then echo STOP; false; fi
    if [ "$code" != "401" ]; then echo STOP; false; fi
    if ! code=$(sudo bash -c 'set -euo pipefail; T=$(sed -n "s/^MAGNETO_API_TOKEN=//p" /etc/magneto-api.env | tr -d "\r\""); if [ -z "$T" ]; then echo "STOP token empty" >&2; false; fi; printf "Authorization: Bearer %s\n" "$T" | curl -s -o /tmp/v161-stats.json -w "%{http_code}" --max-time 5 -H @- "http://192.168.68.109:8000/telemetry/mystique/power/stats?window_s=600"'); then echo STOP; false; fi
    if [ "$code" = "200" ]; then
      if ! sudo cat /tmp/v161-stats.json | jq -e '.schema_version==1 and (.samples|type=="number") and has("w") and has("last") and has("coverage") and has("api_mqtt")' >/dev/null; then echo STOP; false; fi
    elif [ "$code" = "503" ]; then
      if ! sudo cat /tmp/v161-stats.json | jq -e '.detail=="no power_w history yet"' >/dev/null; then echo STOP; false; fi
    else
      echo STOP
      false
    fi
    if ! ccode=$(sudo bash -c 'set -euo pipefail; T=$(sed -n "s/^MAGNETO_API_TOKEN=//p" /etc/magneto-api.env | tr -d "\r\""); if [ -z "$T" ]; then echo "STOP token empty" >&2; false; fi; printf "Authorization: Bearer %s\n" "$T" | curl -s -o /tmp/v161-continuity.json -w "%{http_code}" --max-time 5 -H @- "http://192.168.68.109:8000/telemetry/mystique/power/continuity?window_s=600"'); then echo STOP; false; fi
    if [ "$ccode" = "200" ]; then
      :
    elif [ "$ccode" = "503" ]; then
      :
    else
      echo STOP
      false
    fi
    printf '%s\n' "STAMP=$STAMP" "PIN_NEW=$PIN_NEW" "PHASE=P1" > "$HOME/v161/run-$STAMP/PASS-P1"
  )
fi
```

## [RB] rollback

Works after a partial install. Does not read `BLOCKED`, `PASS-D`, or `PASS-R`. Needs `$HOME/v161/run-$STAMP/ROLLBACK.txt` whose `STAMP`, `PIN_NEW`, and `BK` are this run (`BK` is `/opt/magneto-api-aside/v161-$STAMP`), backups still equal to the BEFORE ids, and `TIMES.txt` for this same run. A missing `main.py` or `mqtt_cache.py` is restored from that backup. A present file that is not the BEFORE blob is moved aside without replacing an existing aside, then restored. `power_stats.py`, if present, is moved aside. Both BEFORE blobs and the absence of `power_stats.py` are checked before any restart. Then restart `magneto-api` only. `/telemetry/mystique/power/stats` must be 404. Mosquitto's start time must still equal `MOS0`.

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
read_times() {
  f="$HOME/v161/run-$STAMP/TIMES.txt"
  if [ ! -f "$f" ]; then echo STOP; false; fi
  if [ "$(sed -n 's/^STAMP=//p' "$f")" != "$STAMP" ]; then echo STOP; false; fi
  if [ "$(sed -n 's/^PIN_NEW=//p' "$f")" != "$PIN_NEW" ]; then echo STOP; false; fi
  API0=$(sed -n 's/^API0=//p' "$f")
  MOS0=$(sed -n 's/^MOS0=//p' "$f")
  if [ -z "$API0" ]; then echo STOP; false; fi
  if [ -z "$MOS0" ]; then echo STOP; false; fi
}
restore_one() {
  name="$1"
  before="$2"
  live="/opt/magneto-api/app/$name"
  if [ ! -e "$live" ]; then
    if ! sudo install -o homeassistant -g homeassistant -m 0644 "$BK/$name" "$live"; then echo STOP; false; fi
    return 0
  fi
  if ! now=$(gid "$live"); then echo STOP; false; fi
  if [ "$now" = "$before" ]; then
    return 0
  fi
  bad="$BK/${name}.bad-$(date +%Y%m%d%H%M%S%N)"
  if [ -e "$bad" ]; then echo STOP; false; fi
  if ! sudo mv -n -- "$live" "$bad"; then echo STOP; false; fi
  if ! sudo install -o homeassistant -g homeassistant -m 0644 "$BK/$name" "$live"; then echo STOP; false; fi
}
if [ -z "${PIN_NEW:-}" ] || [ -z "${STAMP:-}" ]; then
  echo STOP
else
  (
    set -euo pipefail
    if ! sudo -v; then echo STOP; false; fi
    RB="$HOME/v161/run-$STAMP/ROLLBACK.txt"
    if [ ! -f "$RB" ]; then echo STOP; false; fi
    BK=$(sed -n 's/^BK=//p' "$RB")
    file_stamp=$(sed -n 's/^STAMP=//p' "$RB")
    file_pin=$(sed -n 's/^PIN_NEW=//p' "$RB")
    file_main=$(sed -n 's/^MAIN_BEFORE=//p' "$RB")
    file_cache=$(sed -n 's/^CACHE_BEFORE=//p' "$RB")
    if [ -z "$BK" ]; then echo STOP; false; fi
    if [ "$file_stamp" != "$STAMP" ]; then echo STOP; false; fi
    if [ "$file_pin" != "$PIN_NEW" ]; then echo STOP; false; fi
    if [ "$BK" != "/opt/magneto-api-aside/v161-$STAMP" ]; then echo STOP; false; fi
    if [ "$file_main" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if [ "$file_cache" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    if [ ! -f "$BK/main.py" ]; then echo STOP; false; fi
    if [ ! -f "$BK/mqtt_cache.py" ]; then echo STOP; false; fi
    if ! got=$(gid "$BK/main.py"); then echo STOP; false; fi
    if [ "$got" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if ! got=$(gid "$BK/mqtt_cache.py"); then echo STOP; false; fi
    if [ "$got" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    read_times
    if [ -e /opt/magneto-api/app/power_stats.py ]; then
      if [ -e "$BK/power_stats.py.new" ]; then echo STOP; false; fi
      if ! sudo mv -n -- /opt/magneto-api/app/power_stats.py "$BK/power_stats.py.new"; then echo STOP; false; fi
    fi
    restore_one main.py "$MAIN_BEFORE"
    restore_one mqtt_cache.py "$CACHE_BEFORE"
    if [ ! -f /opt/magneto-api/app/main.py ]; then echo STOP; false; fi
    if [ ! -f /opt/magneto-api/app/mqtt_cache.py ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/main.py); then echo STOP; false; fi
    if [ "$got" != "$MAIN_BEFORE" ]; then echo STOP; false; fi
    if ! got=$(gid /opt/magneto-api/app/mqtt_cache.py); then echo STOP; false; fi
    if [ "$got" != "$CACHE_BEFORE" ]; then echo STOP; false; fi
    if [ -e /opt/magneto-api/app/power_stats.py ]; then echo STOP; false; fi
    if ! sudo systemctl restart magneto-api; then echo STOP; false; fi
    st=""
    i=0
    while [ "$i" -lt 30 ]; do
      if ! st=$(sudo systemctl show -p ActiveState --value magneto-api); then echo STOP; false; fi
      if [ "$st" = "active" ]; then
        break
      fi
      i=$((i + 1))
      sleep 1
    done
    if [ "$st" != "active" ]; then echo STOP; false; fi
    if ! API1=$(sudo systemctl show -p ActiveEnterTimestamp --value magneto-api); then echo STOP; false; fi
    if ! MOS1=$(sudo systemctl show -p ActiveEnterTimestamp --value mosquitto); then echo STOP; false; fi
    if [ -z "$API1" ]; then echo STOP; false; fi
    if [ "$API1" = "$API0" ]; then echo STOP; false; fi
    if [ "$MOS1" != "$MOS0" ]; then echo STOP; false; fi
    if ! code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$API/telemetry/mystique/power/stats"); then echo STOP; false; fi
    if [ "$code" != "404" ]; then echo STOP; false; fi
  )
fi
```
