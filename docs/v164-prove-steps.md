# v1.64 prove steps — `GET /telemetry/mystique/energy/months` (frozen)

Frozen copy of paper r4 §7.3–§7.4. Helder only. Bots never touch the Pi.
AFTER ids are filled from approved head `e8af4045b6050f6f874a5ac5c36f98e1dbe35402`. Every block STOPs while a `FILL_AT_PR_HEAD` placeholder remains.


### 7.3 Deploy (Helder only; bots never touch the Pi)

**Rules:**
- `/opt/magneto-api` is **not** a git checkout (`README.md:368`). Never run `git pull` there.
- The service runs as `homeassistant` (`deploy/magneto-api.service:8-9`), and live files are owned by that user.
- Live `.py` files have CRLF endings, so blob ids are taken on CR-stripped bytes (as `docs/v161-prove-steps.md:9`, `:80`).
- Unit: `magneto-api`. Restart only that. Never restart Mosquitto.
- Backups go to the root-owned aside directory `/opt/magneto-api-aside/v164-$STAMP` (v1.61 precedent,
  `docs/v161-prove-steps.md:21`, `:170`). Nothing is deleted; things are only moved aside.
- **Every block runs as `( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; … )`. Every failed check runs
  `echo STOP …; false`.** A block that ends without `PASS <stage>` has failed. Do not go on.
- Each STOP prints twice: the check's own `STOP …` line, then `STOP line N` from the ERR trap. That is expected;
  the first line says why it stopped.
- Helpers never rely on `set -e` inside them: every STOP in a helper is followed by `return 1`. Blocks call
  `pre`, `waitup` and `num` plainly, never on the left of `||`/`&&` or in an `if`. Bash turns errexit off inside a
  function called that way, and r3's `waitup || …` passed a changed MainPID that way.
- Start times are compared as `ActiveEnterTimestampMonotonic` integers (µs since boot), never parsed dates. Each must be
  an integer > 0. The API's must be `-gt` its earlier value, and Mosquitto's must be `=` its earlier value.
- Nothing prints unit settings or environment *values*, except the state path and the fixed checks named below.
- Per-run files live in `$R=$HOME/v164/run-$STAMP`, including every response body. Staged files live in
  `$S=$HOME/v164/stage-$STAMP`. A new `STAMP` means new directories, so a re-run never collides.

**IDs.**
- `app/main.py` BEFORE = `8d7af3afa7a28fa076522aac86453173e89b4493`. This is its blob at 4933506f. The repo copy has 0 CR
  bytes, so the CR-stripped id is the same (checked on the box).
- BEFORE list `prev-app.txt`: 22 lines `<blob> app/<file>.py` from `git ls-tree 4933506f app/`, sha256
  `ea2260d02dd9894601cdfc6d47db7ea394c9fe0c869fd0f157affd46c8fb0c90` (computed on the box from the tree).
- **AFTER ids** at approved head `e8af4045b6050f6f874a5ac5c36f98e1dbe35402` (23 `app/*.py` files):
  `MAIN_AFTER` `e3feb10ca391399de9ccfad85108a00af025dec5`, `MONTHS_AFTER` `54b5e98a29f19820fe87010b7b1129d8b77b93dc`,
  `HEAD_LIST_SHA` `01bc527ad7a425a44fd8236a95b0cc1e4b793b292a48cf11224e54c54a85b4fd`. Every block STOPs while a `FILL_AT_PR_HEAD` placeholder remains.

**HEADER** — paste once per shell after `STAMP=<letters/digits/_/->` (the same value as on the laptop); every block checks it:
```bash
V164_HDR=1; LIVE=/opt/magneto-api/app; API=http://192.168.68.109:8000
MAIN_BEFORE=8d7af3afa7a28fa076522aac86453173e89b4493
PREV_LIST_SHA=ea2260d02dd9894601cdfc6d47db7ea394c9fe0c869fd0f157affd46c8fb0c90
MAIN_AFTER=e3feb10ca391399de9ccfad85108a00af025dec5; MONTHS_AFTER=54b5e98a29f19820fe87010b7b1129d8b77b93dc; HEAD_LIST_SHA=01bc527ad7a425a44fd8236a95b0cc1e4b793b292a48cf11224e54c54a85b4fd
gid(){ sudo cat -- "$1" | tr -d '\r' | git hash-object --stdin; }
num(){ case "${2:-}" in ''|*[!0-9]*) echo "STOP $1 not an integer" >&2; return 1;; esac; printf '%s\n' "$2"; }
mono(){ v=$(systemctl show -p ActiveEnterTimestampMonotonic --value "$1") || return 1; num "$1 start" "$v" >/dev/null || return 1
  [ "$v" -gt 0 ] || { echo "STOP $1 start is 0" >&2; return 1; }; printf '%s\n' "$v"; }
prop(){ v=$(systemctl show -p "$2" --value "$1") || return 1; num "$1 $2" "$v" || return 1; }
envkeys(){ while IFS= read -r -d '' e; do k=${e%%=*}
    if [[ "$k" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then printf '%s ' "$k"; fi; done; return 0; }
unitkeys(){ awk '/^[[:space:]]*[#;]/ {c=0; next} !c && match($0, /^[A-Za-z]+=/) {print substr($0, 1, RLENGTH-1)} {c = /\\$/}'; }
code(){ curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$API$1"; }
acode(){ sudo bash -c 'set -euo pipefail; T=$(sed -n "s/^MAGNETO_API_TOKEN=//p" /etc/magneto-api.env | tr -d "\r\""); [ -n "$T" ]; printf "Authorization: Bearer %s\n" "$T" | curl -s -o "$1" -w "%{http_code}" --max-time 5 -H @- "$0"' "$API$1" "$R/$2.json"; }
stamp(){ { [ "${V164_HDR:-}" = 1 ] && printf '%s\n' "${STAMP:-}" | grep -Eq '^[A-Za-z0-9_-]+$'; } || { echo "STOP header/stamp"; return 1; }
  R="$HOME/v164/run-$STAMP"; S="$HOME/v164/stage-$STAMP"; BK="/opt/magneto-api-aside/v164-$STAMP"; sudo -v || { echo "STOP sudo"; return 1; }; }
pre(){ stamp || return 1; case "$MAIN_AFTER$MONTHS_AFTER$HEAD_LIST_SHA" in *FILL*) echo "STOP AFTER ids not filled"; return 1;; esac; }
get(){ v=$(sed -n "s/^$1=//p" "$R/TIMES.txt") || return 1; [ -n "$v" ] || { echo "STOP $1 missing in TIMES" >&2; return 1; }; printf '%s\n' "$v"; }
listchk(){ [ -s "$1" ] || { echo "STOP no list $1"; return 1; }; n=0; ok=0
  while read -r b f; do n=$((n+1)); g=$(gid "/opt/magneto-api/$f" 2>/dev/null) || g=missing
    if [ "$g" = "$b" ]; then ok=$((ok+1)); else echo "DIFF $f"; fi; done < "$1"
  lv=$(sudo find "$LIVE" -maxdepth 1 -name '*.py' | wc -l) || return 1; echo "app/ $ok/$n = list; live .py $lv"
  [ "$ok" = "$2" ] && [ "$n" = "$2" ] && [ "$lv" = "$2" ]; }
waitup(){ for i in $(seq 1 15); do if [ "$(systemctl is-active magneto-api)" = active ]; then break; fi; sleep 1; done
  [ "$(systemctl is-active magneto-api)" = active ] || { echo "STOP magneto-api not active"; return 1; }
  sleep 10; P1=$(prop magneto-api MainPID) || return 1; N1=$(prop magneto-api NRestarts) || return 1
  [ "$P1" -gt 0 ] || { echo "STOP MainPID 0"; return 1; }
  sleep 5; P2=$(prop magneto-api MainPID) || return 1; N2=$(prop magneto-api NRestarts) || return 1
  [ "$P2" = "$P1" ] || { echo "STOP MainPID changed $P1 -> $P2: restarted on its own"; return 1; }
  [ "$N2" = "$N1" ] || { echo "STOP NRestarts changed $N1 -> $N2: restarted on its own"; return 1; }
  [ "$(systemctl is-active magneto-api)" = active ] || { echo "STOP magneto-api not active"; return 1; }; }
```

**[LAPTOP] Windows — Git Bash only.** Do not use PowerShell 5.1: its `>` writes UTF-16 and would corrupt the lists and
files. Run it in a clone at the approved head, after `STAMP=<same value as on the Pi>`.
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR
  PIN=e8af4045b6050f6f874a5ac5c36f98e1dbe35402; MAIN_AFTER=e3feb10ca391399de9ccfad85108a00af025dec5; MONTHS_AFTER=54b5e98a29f19820fe87010b7b1129d8b77b93dc; HEAD_LIST_SHA=01bc527ad7a425a44fd8236a95b0cc1e4b793b292a48cf11224e54c54a85b4fd
  PREV_LIST_SHA=ea2260d02dd9894601cdfc6d47db7ea394c9fe0c869fd0f157affd46c8fb0c90
  case "$PIN$MAIN_AFTER$MONTHS_AFTER$HEAD_LIST_SHA" in *FILL*) echo "STOP placeholders"; false;; esac
  printf '%s\n' "${STAMP:-}" | grep -Eq '^[A-Za-z0-9_-]+$' || { echo "STOP stamp"; false; }
  printf '%s\n' "$PIN" | grep -Eq '^[0-9a-f]{40}$' || { echo "STOP pin"; false; }
  [ "$(git rev-parse "$PIN:app/main.py")" = "$MAIN_AFTER" ] || { echo "STOP main blob"; false; }
  [ "$(git rev-parse "$PIN:app/energy_months.py")" = "$MONTHS_AFTER" ] || { echo "STOP months blob"; false; }
  D="$HOME/v164-stage-$STAMP"; [ ! -e "$D" ] || { echo "STOP $D exists: pick a new STAMP"; false; }; mkdir -p "$D"
  git ls-tree "$PIN" app/ | awk '$4 ~ /\.py$/ {print $3, $4}' > "$D/head-app.txt"
  git ls-tree 4933506f35d9fb3697bc20f4ff6c4fccfbd58520 app/ | awk '$4 ~ /\.py$/ {print $3, $4}' > "$D/prev-app.txt"
  [ "$(sha256sum < "$D/head-app.txt" | cut -d' ' -f1)" = "$HEAD_LIST_SHA" ] || { echo "STOP head list"; false; }
  [ "$(sha256sum < "$D/prev-app.txt" | cut -d' ' -f1)" = "$PREV_LIST_SHA" ] || { echo "STOP prev list"; false; }
  git show "$PIN:app/main.py" > "$D/main.py"; git show "$PIN:app/energy_months.py" > "$D/energy_months.py"
  for s in "main.py:$MAIN_AFTER" "energy_months.py:$MONTHS_AFTER"; do f="$D/${s%%:*}"
    [ "$(tr -cd '\r' < "$f" | wc -c | tr -d ' ')" = 0 ] || { echo "STOP CR in $f"; false; }
    [ "$(git hash-object --no-filters -- "$f")" = "${s#*:}" ] || { echo "STOP hash $f"; false; }; done
  ssh cyberhome@192.168.68.109 "mkdir -p v164/stage-$STAMP" || { echo "STOP ssh"; false; }
  scp "$D/main.py" "$D/energy_months.py" "$D/head-app.txt" "$D/prev-app.txt" "cyberhome@192.168.68.109:v164/stage-$STAMP/" || { echo "STOP scp"; false; }
  echo PASS LAPTOP )
```
WinSCP may replace `scp` if it copies the four files to `~/v164/stage-$STAMP/`. **Copy `head-app.txt` and
`prev-app.txt` in binary mode:** their sha256 is checked, and text mode would add CRs. The two `.py` files may go in
either mode, because the Pi checks CR-stripped ids.

**[PREFLIGHT] Pi, read-only gate, no token, no env file; prints key names and fixed results only:**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre
  for c in git jq curl; do command -v "$c" >/dev/null || { echo "STOP need $c"; false; }; done
  UNIT=$(systemctl cat magneto-api); UF=$(printf '%s\n' "$UNIT" | sed -n 's/^# \(\/[^ ]*\.\(service\|conf\)\)$/\1/p')
  UK=$(printf '%s\n' "$UNIT" | unitkeys | sort -u | tr '\n' ' '); unset UNIT
  echo "unit files: $(printf '%s\n' "$UF" | tr '\n' ' ')"; echo "unit keys: $UK"
  [ "$(systemctl is-active magneto-api)" = active ] || { echo "STOP magneto-api not active"; false; }
  [ "$(systemctl is-active mosquitto)" = active ] || { echo "STOP mosquitto not active"; false; }
  [ "$(systemctl show -p User --value magneto-api)" = homeassistant ] || { echo "STOP User"; false; }; echo "User ok"
  [ "$(systemctl show -p WorkingDirectory --value magneto-api)" = /opt/magneto-api ] || { echo "STOP WorkingDirectory"; false; }; echo "WorkingDirectory ok"
  systemctl show -p ExecStart --value magneto-api | grep -q -- 'app.main:app --host 192.168.68.109 --port 8000' || { echo "STOP ExecStart"; false; }; echo "ExecStart ok"
  PID=$(prop magneto-api MainPID); [ "$PID" -gt 0 ] || { echo "STOP MainPID 0"; false; }
  EK=$(sudo cat "/proc/$PID/environ" | envkeys); echo "process env keys: $EK"
  SP=$(sudo cat "/proc/$PID/environ" | tr '\0' '\n' | sed -n 's/^MAGNETO_STATE_PATH=//p')
  [ -n "$SP" ] || { echo "STOP MAGNETO_STATE_PATH unset in the running process: persistence is off"; false; }
  case "$SP" in /*) ;; *) echo "STOP MAGNETO_STATE_PATH is not absolute"; false;; esac
  echo "effective state path: $SP"
  sudo test -f "$SP" || { echo "STOP no state file"; false; }
  age=$(( $(date +%s) - $(sudo stat -c %Y "$SP") )); echo "state age ${age}s"
  [ "$age" -le 180 ] || { echo "STOP state.json not written in 180 s"; false; }
  n=$(sudo jq -e 'select(.schema_version==1) | .energy_snapshots | length' "$SP") || { echo "STOP jq"; false; }
  echo "energy_snapshots=$n"; [ "$n" -gt 0 ] || { echo "STOP no snapshots"; false; }
  [ "$(sha256sum < "$S/prev-app.txt" | cut -d' ' -f1)" = "$PREV_LIST_SHA" ] || { echo "STOP prev list"; false; }
  [ "$(sha256sum < "$S/head-app.txt" | cut -d' ' -f1)" = "$HEAD_LIST_SHA" ] || { echo "STOP head list"; false; }
  [ "$(gid "$LIVE/main.py")" = "$MAIN_BEFORE" ] || { echo "STOP live main.py is not 8d7af3af"; false; }
  if sudo test -e "$LIVE/energy_months.py"; then echo "STOP energy_months.py already present"; false; fi
  listchk "$S/prev-app.txt" 22 || { echo "STOP live app/ != 4933506f"; false; }
  for s in "main.py:$MAIN_AFTER" "energy_months.py:$MONTHS_AFTER"; do
    [ "$(tr -d '\r' < "$S/${s%%:*}" | git hash-object --stdin)" = "${s#*:}" ] || { echo "STOP staged ${s%%:*}"; false; }; done
  MOS0=$(mono mosquitto); API0=$(mono magneto-api)
  [ ! -e "$R" ] || { echo "STOP $R exists: pick a new STAMP"; false; }; mkdir -p "$R"
  printf 'MOS0=%s\nAPI0=%s\n' "$MOS0" "$API0" > "$R/TIMES.txt"; cat "$R/TIMES.txt"
  echo PASS PREFLIGHT )
```

PREFLIGHT reads the **effective** `MAGNETO_STATE_PATH` from the running process (`/proc/$PID/environ`), which already
includes any `EnvironmentFile=` override. It must be an absolute path. Only that one value is printed.
- Key names come from the same NUL-separated environ via `envkeys`: each entry is split at its first `=`, and only a
  name matching `^[A-Za-z_][A-Za-z0-9_]*$` is printed. Parsing `systemctl show -p Environment` is dropped: it joins
  entries with spaces, so `X="ab cd=ef"` leaked `cd` in r3, and a token filter alone would still pass `cd=`.
- `unit files` are the `# /….service|.conf` header lines of `systemctl cat` (the unit and its drop-ins), paths only.
  `unit keys` skips comments and continuation lines, so a value wrapped with `\` cannot leak as a key. `/proc/$PID/environ` also holds the token, so
it goes only into the `sed` pipe and is never shown or stored. If the variable is unset, the code has **no default
path**: `state_path()` returns `None` (`state_persist.py:27-31`) and persistence is off (`mqtt_cache.py:2447-2450`,
"state persistence disabled"). PREFLIGHT STOPs in that case. The JSON key is `energy_snapshots`: written at
`mqtt_cache.py:2128-2132`, read at `:2305-2307`, salvaged at `:2455`.

**[BASELINE] Pi, read-only, token via `acode` (accepted as-is; bodies now under `$R`):**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre; [ -f "$R/TIMES.txt" ] || { echo "STOP no PREFLIGHT"; false; }
  BC0=$(acode /telemetry/mystique/energy/bill-check base-billcheck); PS0=$(acode /telemetry/mystique/power/stats base-powerstats)
  M0=$(acode "/telemetry/mystique/energy/months?months=3" base-months); echo "bill-check $BC0; power/stats $PS0; months $M0"
  [ "$M0" = 404 ] || { echo "STOP months route already answers"; false; }
  case "$PS0" in 200|503) ;; *) echo "STOP power/stats $PS0"; false;; esac
  printf 'BC0=%s\n' "$BC0" >> "$R/TIMES.txt"; echo PASS BASELINE )
```

**[BACKUP] Pi:**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre; get BC0 >/dev/null
  if sudo test -e "$BK"; then echo "STOP $BK exists"; false; fi
  sudo mkdir -p /opt/magneto-api-aside; sudo mkdir -m 0700 "$BK"
  [ "$(sudo stat -c %U:%G "$BK")" = root:root ] || { echo "STOP $BK not root-owned"; false; }
  sudo install -o root -g root -m 0644 "$LIVE/main.py" "$BK/main.py"
  [ "$(gid "$BK/main.py")" = "$MAIN_BEFORE" ] || { echo "STOP backup is not 8d7af3af"; false; }
  if sudo test -e "$LIVE/energy_months.py"; then echo "STOP energy_months.py present"; false; fi
  printf 'STAMP=%s\nMAIN_BEFORE=%s\nenergy_months.py=absent\n' "$STAMP" "$MAIN_BEFORE" | sudo tee "$BK/ROLLBACK.txt" >/dev/null
  echo PASS BACKUP )
```

**[INSTALL] Pi: copy, then FILES (live app/ 23/23 = head), no restart:**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre
  sudo grep -qx "STAMP=$STAMP" "$BK/ROLLBACK.txt" || { echo "STOP no BACKUP"; false; }
  [ "$(gid "$BK/main.py")" = "$MAIN_BEFORE" ] || { echo "STOP backup hash"; false; }
  sudo install -o homeassistant -g homeassistant -m 0644 "$S/main.py" "$LIVE/main.py"
  sudo install -o homeassistant -g homeassistant -m 0644 "$S/energy_months.py" "$LIVE/energy_months.py"
  [ "$(gid "$LIVE/main.py")" = "$MAIN_AFTER" ] || { echo "STOP live main.py"; false; }
  [ "$(gid "$LIVE/energy_months.py")" = "$MONTHS_AFTER" ] || { echo "STOP live energy_months.py"; false; }
  listchk "$S/head-app.txt" 23 || { echo "STOP live app/ != head: run ROLLBACK"; false; }
  echo PASS INSTALL )
```

**[RESTART] Pi, `magneto-api` only:**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre; MOS0=$(get MOS0); API0=$(get API0)
  num MOS0 "$MOS0" >/dev/null; num API0 "$API0" >/dev/null
  listchk "$S/head-app.txt" 23 || { echo "STOP files"; false; }
  [ "$(mono mosquitto)" = "$MOS0" ] || { echo "STOP mosquitto moved before restart"; false; }
  sudo systemctl restart magneto-api
  waitup
  API1=$(mono magneto-api); MOS1=$(mono mosquitto); echo "api $API0 -> $API1; mosquitto $MOS0 / $MOS1"
  [ "$API1" -gt "$API0" ] || { echo "STOP api start not newer"; false; }
  [ "$MOS1" = "$MOS0" ] || { echo "STOP mosquitto start changed"; false; }
  PID1=$(prop magneto-api MainPID); NR1=$(prop magneto-api NRestarts)
  [ "$PID1" = "$P2" ] && [ "$NR1" = "$N2" ] || { echo "STOP MainPID/NRestarts moved after waitup"; false; }
  printf 'API1=%s\nPID1=%s\nNR1=%s\n' "$API1" "$PID1" "$NR1" >> "$R/TIMES.txt"
  echo PASS RESTART )
```
If RESTART STOPs after the `systemctl restart`, run ROLLBACK (§7.4).

**[LIVE] Pi (order fixed; anything else, including any 503, is STOP):**
```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; pre; BC0=$(get BC0); MOS0=$(get MOS0)
  PID1=$(get PID1); NR1=$(get NR1); P=$(prop magneto-api MainPID); N=$(prop magneto-api NRestarts)
  [ "$P" = "$PID1" ] && [ "$N" = "$NR1" ] || { echo "STOP magneto-api restarted since RESTART"; false; }
  U="/telemetry/mystique/energy/months"
  c=$(code "$U?months=3"); [ "$c" = 401 ] || { echo "STOP no-bearer gave $c"; false; }
  c=$(acode "$U?months=0" live-months0); [ "$c" = 422 ] || { echo "STOP months=0 gave $c"; false; }
  c=$(acode "$U?months=3" live-months3)
  if [ "$c" = 503 ]; then echo "STOP months=3 gave 503: report; do not restart again"; false; fi
  [ "$c" = 200 ] || { echo "STOP months=3 gave $c"; false; }
  sudo jq -e --arg d "$(TZ=Europe/Lisbon date +%F)" '.schema_version==1 and .tz=="Europe/Lisbon" and .today==$d
    and (.months|length)==3 and .months[-1].month==(.today[0:7])
    and (.months[-1].status as $s | $s=="in_progress" or $s=="pending" or $s=="unknown") and (.totals|has("months_pending"))' "$R/live-months3.json" >/dev/null || { echo "STOP 200 shape"; false; }
  sudo jq -c '.months[]|[.month,.status,.kwh,.days_covered]' "$R/live-months3.json"
  b=$(acode /telemetry/mystique/energy/bill-check live-billcheck); [ "$b" = "$BC0" ] || { echo "STOP bill-check $BC0 -> $b"; false; }
  p=$(acode /telemetry/mystique/power/stats live-powerstats); case "$p" in 200|503) ;; *) echo "STOP power/stats $p"; false;; esac
  [ "$(mono mosquitto)" = "$MOS0" ] || { echo "STOP mosquitto"; false; }
  echo PASS LIVE )
```
- **Any 503 from the new route is STOP: report it, and do not restart again.** PREFLIGHT proved that snapshots
  exist, so `no energy snapshots yet` after the restart would mean they did not reload. That is the data-loss case the
  gate guards against.
- The current month row can only be `in_progress`, `pending` or `unknown` (§1.2 "Current month"). Past months use
  `ok`/`partial`/`unknown`/`pending`, so LIVE accepts exactly the three current-month statuses.
- `.today` must equal the Pi's Lisbon date. Running LIVE in the seconds around local midnight can STOP on that check
  alone; if so, re-run LIVE only.
- `/health` is **not** used as a version proof (`main.py:186-195` carries no version).

### 7.4 [ROLLBACK] Pi (verified; needs only the HEADER, not the AFTER ids)

```bash
( set -Eeuo pipefail; trap 'echo "STOP line $LINENO"' ERR; stamp
  sudo grep -qx "STAMP=$STAMP" "$BK/ROLLBACK.txt" && sudo grep -qx 'energy_months.py=absent' "$BK/ROLLBACK.txt" || { echo "STOP no backup record"; false; }
  [ "$(gid "$BK/main.py")" = "$MAIN_BEFORE" ] || { echo "STOP backup hash"; false; }
  BC0=$(get BC0); MOS0=$(get MOS0); num MOS0 "$MOS0" >/dev/null
  [ "$(systemctl is-active mosquitto)" = active ] || { echo "STOP mosquitto not active"; false; }
  if sudo test -e "$LIVE/energy_months.py"; then
    if sudo test -e "$BK/energy_months.py.new"; then echo "STOP aside target exists"; false; fi
    sudo mv -n -- "$LIVE/energy_months.py" "$BK/energy_months.py.new"; fi
  sudo install -o homeassistant -g homeassistant -m 0644 "$BK/main.py" "$LIVE/main.py"
  [ "$(gid "$LIVE/main.py")" = "$MAIN_BEFORE" ] || { echo "STOP live main.py"; false; }
  if sudo test -e "$LIVE/energy_months.py"; then echo "STOP energy_months.py still live"; false; fi
  listchk "$S/prev-app.txt" 22 || { echo "STOP live app/ != 4933506f"; false; }
  A0=$(mono magneto-api); sudo systemctl restart magneto-api; waitup
  A1=$(mono magneto-api); [ "$A1" -gt "$A0" ] || { echo "STOP api start not newer"; false; }
  [ "$(mono mosquitto)" = "$MOS0" ] || { echo "STOP mosquitto start changed"; false; }
  c=$(acode "/telemetry/mystique/energy/months?months=3" rb-months); [ "$c" = 404 ] || { echo "STOP months gave $c"; false; }
  b=$(acode /telemetry/mystique/energy/bill-check rb-billcheck); [ "$b" = "$BC0" ] || { echo "STOP bill-check $BC0 -> $b"; false; }
  p=$(acode /telemetry/mystique/power/stats rb-powerstats); case "$p" in 200|503) ;; *) echo "STOP power/stats $p"; false;; esac
  echo PASS ROLLBACK )
```
`state.json` needs no action (§5). The backup and `energy_months.py.new` stay in the aside directory. Nothing is deleted.
Rollback needs `TIMES.txt` from PREFLIGHT and BASELINE. Without it, it STOPs before changing anything.
