#!/bin/bash
# Replay the v1.61 prove-doc blocks and check the phase-marker chain.
# No Pi, no token, no app files, no mount namespace. Host paths in the blocks are
# rewritten into a temp sandbox; stubs cover sudo, systemctl, curl, git, ssh, and scp.
# If that isolation cannot be proved, the script exits 2 and does not print SUMMARY.
# A passing run means a stale downstream PASS cannot authorize R or P1.
set -u
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DOC="$ROOT/docs/v161-prove-steps.md"
if [ ! -f "$DOC" ]; then
  echo "STOP missing $DOC" >&2
  exit 2
fi

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
LIVE="$WORK/sandbox/live-api"
ASIDE="$WORK/sandbox/aside-api"
FAKE_ENV="$WORK/sandbox/magneto-api.env"
FAKE_STATS="$WORK/sandbox/v161-stats.json"
FAKE_CONT="$WORK/sandbox/v161-continuity.json"
case "$LIVE" in
  *"/opt/magneto-api"*) echo "STOP sandbox path collides with the host tree" >&2; exit 2 ;;
esac
if ! python3 - "$DOC" "$WORK" "$LIVE" "$ASIDE" "$FAKE_ENV" "$FAKE_STATS" "$FAKE_CONT" << 'PY'
import pathlib, re, sys
doc, work, live, aside, envf, stats, cont = sys.argv[1:]
text = pathlib.Path(doc).read_text()
blocks = re.findall(r"```bash\n(.*?)```", text, re.S)
names = ["W", "P0", "B", "D", "R", "P1", "RB"]
if len(blocks) != len(names):
    raise SystemExit(f"expected {len(names)} bash blocks, found {len(blocks)}")
leaks = []
for name, body in zip(names, blocks):
    new = body.replace("/opt/magneto-api-aside", aside)
    new = new.replace("/opt/magneto-api", live)
    new = new.replace("/etc/magneto-api.env", envf)
    new = new.replace("/tmp/v161-stats.json", stats)
    new = new.replace("/tmp/v161-continuity.json", cont)
    for bad in ("/opt/magneto-api", "/etc/magneto-api.env", "/tmp/v161-"):
        if bad in new:
            leaks.append(f"{name} still contains {bad}")
    pathlib.Path(work, f"block-{name}.sh").write_text(new)
if leaks:
    raise SystemExit("STOP isolation rewrite failed: " + "; ".join(leaks))
sample = pathlib.Path(work, "block-B.sh").read_text() + pathlib.Path(work, "block-RB.sh").read_text()
if live not in sample or aside not in sample:
    raise SystemExit("STOP rewritten blocks do not use the sandbox")
PY
then
  echo "STOP isolation setup failed" >&2
  exit 2
fi

mkdir -p "$WORK/bin"
cat > "$WORK/bin/sudo" << 'EOF'
#!/bin/bash
if [ "${1:-}" = "-v" ]; then exit 0; fi
if [ "${1:-}" = "cat" ]; then
  shift
  if [ "${1:-}" = "--" ]; then shift; fi
  exec /bin/cat -- "${1:?}"
fi
if [ "${1:-}" = "install" ]; then
  shift
  args=()
  while [ $# -gt 0 ]; do
    case "$1" in
      -o|-g) shift 2 ;;
      *) args+=("$1"); shift ;;
    esac
  done
  exec /usr/bin/install "${args[@]}"
fi
exec "$@"
EOF
cat > "$WORK/bin/systemctl" << 'EOF'
#!/bin/bash
sim="${SIM:?}"
if [ "${1:-}" = "restart" ]; then
  if [ "${2:-}" != "magneto-api" ]; then echo STOP >&2; exit 1; fi
  n=$(cat "$sim/restarts")
  n=$((n + 1))
  printf '%s\n' "$n" > "$sim/restarts"
  printf '2020-01-01 00:%02d:00\n' "$n" > "$sim/api_ts"
  exit 0
fi
if [ "${1:-}" = "show" ]; then
  prop="" unit=""
  shift
  while [ $# -gt 0 ]; do
    case "$1" in
      -p) prop="$2"; shift 2 ;;
      --value) shift ;;
      *) unit="$1"; shift ;;
    esac
  done
  if [ "$prop" = "ActiveState" ]; then printf '%s\n' active; exit 0; fi
  if [ "$prop" = "ActiveEnterTimestamp" ]; then
    if [ "$unit" = "mosquitto" ]; then cat "$sim/mos_ts"; exit 0; fi
    if [ "$unit" = "magneto-api" ]; then cat "$sim/api_ts"; exit 0; fi
  fi
fi
echo STOP >&2
exit 1
EOF
cat > "$WORK/bin/curl" << 'EOF'
#!/bin/bash
url=""
while [ $# -gt 0 ]; do
  case "$1" in
    -s|-S) shift ;;
    -o) shift 2 ;;
    -w) shift 2 ;;
    --max-time) shift 2 ;;
    -H) if [ "${2:-}" = "@-" ]; then cat >/dev/null; fi; shift 2 ;;
    *) url="$1"; shift ;;
  esac
done
printf 'curl %s\n' "$url" >> "${SIM:?}/curl.log"
if printf '%s' "$url" | grep -q 'power/stats'; then
  mode=$(cat "${SIM:?}/curl_mode")
  if [ "$mode" = "rb" ]; then printf '%s' 404; exit 0; fi
  printf '%s' 401
  exit 0
fi
printf '%s' 500
exit 0
EOF
cat > "$WORK/bin/git" << 'EOF'
#!/bin/bash
case "${1:-}" in
  rev-parse|hash-object|show) exec /usr/bin/git -c safe.directory='*' "$@" ;;
esac
echo STOP >&2
exit 1
EOF
cat > "$WORK/bin/ssh" << 'EOF'
#!/bin/bash
shift
if [ "${1:-}" = "bash -s" ] || { [ "${1:-}" = "bash" ] && [ "${2:-}" = "-s" ]; }; then
  exec env HOME="${PI_HOME:?}" bash -s
fi
exec env HOME="${PI_HOME:?}" bash -c "$*"
EOF
cat > "$WORK/bin/scp" << 'EOF'
#!/bin/bash
src="" dest=""
while [ $# -gt 0 ]; do
  case "$1" in
    -r) shift ;;
    -*) echo STOP >&2; exit 1 ;;
    *)
      if [ -z "$src" ]; then src="$1"; else dest="$1"; fi
      shift ;;
  esac
done
rel="${dest#*:}"
mkdir -p "${PI_HOME:?}/$rel"
cp -a "${src%/}/." "${PI_HOME:?}/$rel/"
EOF
cat > "$WORK/bin/date" << 'EOF'
#!/bin/bash
if [ -n "${SIM_FIXED_DATE:-}" ]; then
  printf '%s\n' "$SIM_FIXED_DATE"
  exit 0
fi
exec /usr/bin/date "$@"
EOF
cat > "$WORK/bin/mv" << 'EOF'
#!/bin/bash
if [ "${1:-}" = "-f" ]; then
  mode=ok
  [ -f "${SIM:?}/mv_mode" ] && mode=$(cat "${SIM:?}/mv_mode")
  if [ "$mode" = "fail-mv-f" ]; then
    exit 1
  fi
fi
if [ "${1:-}" = "-n" ]; then
  nfile="${SIM:?}/mv_n"
  n=0
  [ -f "$nfile" ] && n=$(cat "$nfile")
  n=$((n + 1))
  printf '%s\n' "$n" > "$nfile"
  mode=ok
  [ -f "${SIM:?}/mv_mode" ] && mode=$(cat "${SIM:?}/mv_mode")
  case "$mode" in
    fail-first) [ "$n" = 1 ] && exit 1 ;;
    fail-middle) [ "$n" = 2 ] && exit 1 ;;
  esac
fi
exec /bin/mv "$@"
EOF
chmod +x "$WORK/bin/"*

export PATH="$WORK/bin:$PATH"
for c in sudo systemctl curl git ssh scp date mv; do
  got=$(command -v "$c" || true)
  if [ "$got" != "$WORK/bin/$c" ]; then
    echo "STOP stub $c is not isolated (${got:-missing})" >&2
    exit 2
  fi
done

cat > "$WORK/inner.sh" << EOS
#!/bin/bash
set -u
export SIM="$WORK"
export PATH="$WORK/bin:\$PATH"
export REPO="$ROOT"
LIVE="$LIVE"
case "\$LIVE" in
  *"/opt/magneto-api"*) echo "STOP sandbox path collides with the host tree" >&2; exit 2 ;;
esac
if grep -l -e '/opt/magneto-api' -e '/etc/magneto-api.env' -e '/tmp/v161-' "\$SIM"/block-*.sh >/dev/null 2>&1; then
  echo "STOP block still names a host path" >&2
  exit 2
fi
cd "$ROOT"
PIN=52cd5715d365989334f58c29f4c12b5b0e300794
OLD=0745c4f7cf31a3fb22d7855ef3838058b48ef2c9
need_obj() {
  if ! /usr/bin/git cat-file -e "\$1" >/dev/null 2>&1; then
    echo "STOP required git object missing: \$1" >&2
    exit 2
  fi
}
need_obj "\$OLD^{commit}"
need_obj "\$PIN^{commit}"
need_obj "\$OLD:app/main.py"
need_obj "\$OLD:app/mqtt_cache.py"
need_obj "\$PIN:app/main.py"
need_obj "\$PIN:app/mqtt_cache.py"
need_obj "\$PIN:app/power_stats.py"
MAIN_BEFORE=898c0731e0862fd0e05841d5f9da3736b39ec90b
CACHE_BEFORE=653b31e32805df910e92eb3a77a8cdc6723fc1ad
MAIN_AFTER=8d7af3afa7a28fa076522aac86453173e89b4493
pass=0
fail=0
report() {
  if [ "\$1" = pass ]; then pass=\$((pass + 1)); printf 'PASS %s\n' "\$2"
  else fail=\$((fail + 1)); printf 'FAIL %s\n' "\$2"; fi
}
reset_svc() {
  printf '0\n' > "\$SIM/restarts"
  printf '2020-01-01 00:00:00\n' > "\$SIM/api_ts"
  printf 'MosquittoStart\n' > "\$SIM/mos_ts"
  printf 'prove\n' > "\$SIM/curl_mode"
  printf 'ok\n' > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  unset SIM_FIXED_DATE
  : > "\$SIM/curl.log"
}
fresh() {
  STAMP="\$1"
  export STAMP
  rm -rf "\$SIM/laptop" "\$SIM/pi" "\$LIVE" "$ASIDE"
  mkdir -p "\$SIM/laptop" "\$SIM/pi" "\$LIVE/app"
  export PI_HOME="\$SIM/pi"
  reset_svc
  git show "\$OLD:app/main.py" > "\$LIVE/app/main.py"
  git show "\$OLD:app/mqtt_cache.py" > "\$LIVE/app/mqtt_cache.py"
}
runp() {
  HOME="\$2" PIN_NEW="\$PIN" STAMP="\$STAMP" bash "\$SIM/block-\$1.sh" > "\$SIM/out.txt" 2>&1
  echo \$? > "\$SIM/rc.txt"
}
rc() { cat "\$SIM/rc.txt"; }
restarts() { cat "\$SIM/restarts"; }
stopped() { grep -q '^STOP$' "\$SIM/out.txt"; }
mark() { echo "\$SIM/pi/v161/run-\$STAMP/PASS-\$1"; }
plant() {
  mkdir -p "\$SIM/pi/v161/run-\$STAMP"
  printf '%s\n' "STAMP=\$STAMP" "PIN_NEW=\$PIN" "PHASE=\$1" > "\$(mark "\$1")"
}
plant_times() {
  mkdir -p "\$SIM/pi/v161/run-\$STAMP"
  printf '%s\n' "STAMP=\$STAMP" "PIN_NEW=\$PIN" "MOS0=MosquittoStart" "API0=ApiStartOld" > "\$SIM/pi/v161/run-\$STAMP/TIMES.txt"
}
bringup() {
  local stamp="\$1" last="\$2"
  fresh "\$stamp"
  runp W "\$SIM/laptop" || return 1
  [ "\$(rc)" -eq 0 ] || return 1
  runp P0 "\$SIM/pi" || return 1
  [ "\$(rc)" -eq 0 ] || return 1
  runp B "\$SIM/pi" || return 1
  [ "\$(rc)" -eq 0 ] || return 1
  if [ "\$last" = B ]; then return 0; fi
  runp D "\$SIM/pi" || return 1
  [ "\$(rc)" -eq 0 ] || return 1
  if [ "\$last" = D ]; then return 0; fi
  runp R "\$SIM/pi" || return 1
  [ "\$(rc)" -eq 0 ] || return 1
  return 0
}

# 1. Ancestor retry fails: B then D pass, B retry stops, D retry stops, R must not restart.
if bringup bfail D; then
  runp B "\$SIM/pi"
  b_rc=\$(rc)
  runp D "\$SIM/pi"
  d_rc=\$(rc)
  runp R "\$SIM/pi"
  if [ "\$b_rc" -ne 0 ] && [ "\$d_rc" -ne 0 ] && stopped && [ "\$(rc)" -ne 0 ] && [ "\$(restarts)" = 0 ]; then
    report pass "b-retry-fails-then-r-refuses"
  else
    report fail "b-retry-fails-then-r-refuses b_rc=\$b_rc d_rc=\$d_rc r_rc=\$(rc) restarts=\$(restarts)"
  fi
else
  report fail "b-retry-fails-then-r-refuses bringup"
fi

# 2. Ancestor retry succeeds: D is redone, old R must not authorize P1, then a new R may run.
if bringup dok R; then
  before=\$(restarts)
  runp D "\$SIM/pi"
  d_rc=\$(rc)
  if [ -f "\$(mark R)" ]; then r_left=yes; else r_left=no; fi
  : > "\$SIM/curl.log"
  runp P1 "\$SIM/pi"
  curls=\$(wc -l < "\$SIM/curl.log" | tr -d ' ')
  p1_stop=no
  if stopped; then p1_stop=yes; fi
  # P1's refusal is a failed attempt. A later R is allowed only after D succeeds again.
  runp D "\$SIM/pi"
  d2=\$(rc)
  runp R "\$SIM/pi"
  if [ "\$d_rc" -eq 0 ] && [ "\$curls" = 0 ] && [ "\$p1_stop" = yes ] \
    && [ "\$d2" -eq 0 ] && [ "\$(rc)" -eq 0 ] && [ "\$(restarts)" = "\$((before + 1))" ]; then
    report pass "d-retry-succeeds-old-r-cannot-authorize-p1"
  else
    report fail "d-retry-succeeds-old-r-cannot-authorize-p1 d_rc=\$d_rc curls=\$curls r_left=\$r_left p1_stop=\$p1_stop d2=\$d2 r_rc=\$(rc) restarts=\$(restarts) before=\$before"
  fi
else
  report fail "d-retry-succeeds-old-r-cannot-authorize-p1 bringup"
fi

# 3. Ancestor retry succeeds: P0 redone before install clears B and a planted D.
if bringup p0ok B; then
  plant D
  plant R
  runp P0 "\$SIM/pi"
  p_rc=\$(rc)
  runp R "\$SIM/pi"
  if [ "\$p_rc" -eq 0 ] && [ "\$(rc)" -ne 0 ] && stopped && [ "\$(restarts)" = 0 ]; then
    report pass "p0-retry-succeeds-clears-downstream"
  else
    report fail "p0-retry-succeeds-clears-downstream p_rc=\$p_rc r_rc=\$(rc) restarts=\$(restarts) B=\$([ -f "\$(mark B)" ] && echo yes || echo no) D=\$([ -f "\$(mark D)" ] && echo yes || echo no)"
  fi
else
  report fail "p0-retry-succeeds-clears-downstream bringup"
fi

# 4. Ancestor retry succeeds: R redone clears a planted P1.
if bringup rok R; then
  plant P1
  before=\$(restarts)
  runp R "\$SIM/pi"
  if [ "\$(rc)" -eq 0 ] && [ "\$(restarts)" = "\$((before + 1))" ]; then
    report pass "r-retry-succeeds-clears-p1"
  else
    report fail "r-retry-succeeds-clears-p1 rc=\$(rc) restarts=\$(restarts) P1=\$([ -f "\$(mark P1)" ] && echo yes || echo no)"
  fi
else
  report fail "r-retry-succeeds-clears-p1 bringup"
fi

# 5-10. Early predecessor failure. Downstream auth must already be gone, so R does not restart.
early() {
  local name="\$1" phase="\$2"
  fresh "\$name"
  plant_times
  case "\$phase" in
    W)
      mkdir -p "\$SIM/laptop/v161/stage-\$STAMP/app"
      plant D
      runp W "\$SIM/laptop"
      ;;
    P0)
      plant P0; plant B; plant D; plant R; plant P1
      runp P0 "\$SIM/pi"
      ;;
    B)
      plant B; plant D; plant R; plant P1
      runp B "\$SIM/pi"
      ;;
    D)
      plant D; plant R; plant P1
      runp D "\$SIM/pi"
      ;;
    R)
      plant R; plant P1
      runp R "\$SIM/pi"
      ;;
    P1)
      plant P1
      : > "\$SIM/curl.log"
      runp P1 "\$SIM/pi"
      ;;
  esac
  phase_rc=\$(rc)
  runp R "\$SIM/pi"
  r_rc=\$(rc)
  curls=\$(wc -l < "\$SIM/curl.log" | tr -d ' ')
  if [ "\$phase" = P1 ]; then
    if [ "\$phase_rc" -ne 0 ] && stopped && [ "\$curls" = 0 ]; then
      report pass "early-\$phase-missing-predecessor"
    else
      report fail "early-\$phase-missing-predecessor rc=\$phase_rc curls=\$curls"
    fi
    return
  fi
  if [ "\$phase" = R ]; then
    : > "\$SIM/curl.log"
    runp P1 "\$SIM/pi"
    curls=\$(wc -l < "\$SIM/curl.log" | tr -d ' ')
    if [ "\$phase_rc" -ne 0 ] && [ "\$r_rc" -ne 0 ] && [ "\$(restarts)" = 0 ] && [ "\$curls" = 0 ] && stopped; then
      report pass "early-R-missing-D-p1-refuses"
    else
      report fail "early-R-missing-D-p1-refuses phase_rc=\$phase_rc r_rc=\$r_rc restarts=\$(restarts) curls=\$curls"
    fi
    return
  fi
  if [ "\$phase_rc" -ne 0 ] && [ "\$r_rc" -ne 0 ] && stopped && [ "\$(restarts)" = 0 ]; then
    report pass "early-\$phase-missing-predecessor-r-refuses"
  else
    report fail "early-\$phase-missing-predecessor-r-refuses phase_rc=\$phase_rc r_rc=\$r_rc restarts=\$(restarts) D=\$([ -f "\$(mark D)" ] && echo yes || echo no)"
  fi
}
early ew W
early ep0 P0
early eb B
early ed D
early er R
early ep1 P1

# RB stays usable from ROLLBACK.txt with no PASS-D and no PASS-R.
if bringup rbindep D; then
  rm -f "\$(mark D)" "\$(mark B)"
  printf 'rb\n' > "\$SIM/curl_mode"
  runp RB "\$SIM/pi"
  if [ "\$(rc)" -eq 0 ] && [ ! -e "\$LIVE/app/power_stats.py" ] && ! stopped; then
    report pass "rb-independent-of-pass-markers"
  else
    report fail "rb-independent-of-pass-markers rc=\$(rc)"
  fi
else
  report fail "rb-independent-of-pass-markers bringup"
fi

# Cleanup is not atomic. A move that fails must still leave R unable to restart.
inject_b() {
  local name="\$1" mode="\$2"
  if ! bringup "\$name" D; then
    report fail "\$name bringup"
    return
  fi
  printf '%s\n' "\$mode" > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  runp B "\$SIM/pi"
  b_rc=\$(rc)
  d_left=no
  [ -f "\$(mark D)" ] && d_left=yes
  printf 'ok\n' > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  unset SIM_FIXED_DATE
  runp R "\$SIM/pi"
  if [ "\$b_rc" -ne 0 ] && stopped && [ "\$(rc)" -ne 0 ] && [ "\$(restarts)" = 0 ]; then
    report pass "\$name"
  else
    report fail "\$name b_rc=\$b_rc r_rc=\$(rc) restarts=\$(restarts) D=\$d_left"
  fi
}
inject_b cleanup-move-fails-at-first-aside fail-first
inject_b cleanup-move-fails-in-the-middle fail-middle
if bringup bcollide D; then
  export SIM_FIXED_DATE=collidestamp
  printf 'kept\n' > "\$SIM/pi/v161/run-\$STAMP/PASS-B.aside-collidestamp"
  printf 'ok\n' > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  runp B "\$SIM/pi"
  b_rc=\$(rc)
  d_left=no
  [ -f "\$(mark D)" ] && d_left=yes
  sentinel=\$(cat "\$SIM/pi/v161/run-\$STAMP/PASS-B.aside-collidestamp")
  unset SIM_FIXED_DATE
  runp R "\$SIM/pi"
  if [ "\$b_rc" -ne 0 ] && [ "\$sentinel" = kept ] && stopped && [ "\$(rc)" -ne 0 ] && [ "\$(restarts)" = 0 ]; then
    report pass "aside-collision-r-refuses"
  else
    report fail "aside-collision-r-refuses b_rc=\$b_rc r_rc=\$(rc) restarts=\$(restarts) D=\$d_left sentinel=\$sentinel"
  fi
else
  unset SIM_FIXED_DATE
  report fail "aside-collision-r-refuses bringup"
fi
if bringup pinbad D; then
  sed -i 's/^PIN_NEW=.*/PIN_NEW=0000000000000000000000000000000000000000/' "\$(mark B)"
  runp D "\$SIM/pi"
  d_rc=\$(rc)
  runp R "\$SIM/pi"
  if [ "\$d_rc" -ne 0 ] && stopped && [ "\$(rc)" -ne 0 ] && [ "\$(restarts)" = 0 ]; then
    report pass "pin-mismatch-r-refuses"
  else
    report fail "pin-mismatch-r-refuses d_rc=\$d_rc r_rc=\$(rc) restarts=\$(restarts)"
  fi
else
  report fail "pin-mismatch-r-refuses bringup"
fi
if bringup stampbad D; then
  sed -i 's/^STAMP=.*/STAMP=OTHERSTAMP/' "\$SIM/pi/v161/run-\$STAMP/ROLLBACK.txt"
  runp R "\$SIM/pi"
  if [ "\$(rc)" -ne 0 ] && stopped && [ "\$(restarts)" = 0 ]; then
    report pass "stamp-mismatch-r-refuses"
  else
    report fail "stamp-mismatch-r-refuses r_rc=\$(rc) restarts=\$(restarts)"
  fi
else
  report fail "stamp-mismatch-r-refuses bringup"
fi

# Trace 1: publishing BLOCKED (mv -f) fails before PASS files are touched.
if bringup t1 D; then
  printf 'fail-mv-f\n' > "\$SIM/mv_mode"
  runp B "\$SIM/pi"
  b_rc=\$(rc)
  printf 'ok\n' > "\$SIM/mv_mode"
  d_left=no
  [ -f "\$(mark D)" ] && d_left=yes
  blocked=no
  [ -f "\$SIM/pi/v161/run-\$STAMP/BLOCKED" ] && blocked=yes
  runp R "\$SIM/pi"
  if [ "\$b_rc" -ne 0 ] && [ "\$d_left" = yes ] && [ "\$blocked" = no ] && [ "\$(rc)" -ne 0 ] && stopped && [ "\$(restarts)" = 0 ]; then
    report pass "trace1-mv-f-block-publish-fails-r-refuses"
  else
    report fail "trace1-mv-f-block-publish-fails-r-refuses b_rc=\$b_rc r_rc=\$(rc) restarts=\$(restarts) D=\$d_left blocked=\$blocked"
  fi
else
  report fail "trace1-mv-f-block-publish-fails-r-refuses bringup"
fi
# Trace 2: B's first aside fails (BLOCKED stays, old B stays). D must not clear that and let R restart.
if bringup t2 D; then
  printf 'fail-first\n' > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  runp B "\$SIM/pi"
  b_rc=\$(rc)
  printf 'ok\n' > "\$SIM/mv_mode"
  printf '0\n' > "\$SIM/mv_n"
  runp D "\$SIM/pi"
  d_rc=\$(rc)
  runp R "\$SIM/pi"
  if [ "\$b_rc" -ne 0 ] && [ "\$d_rc" -ne 0 ] && [ "\$(rc)" -ne 0 ] && stopped && [ "\$(restarts)" = 0 ]; then
    report pass "trace2-aside-fails-d-cannot-clear-r-refuses"
  else
    report fail "trace2-aside-fails-d-cannot-clear-r-refuses b_rc=\$b_rc d_rc=\$d_rc r_rc=\$(rc) restarts=\$(restarts)"
  fi
else
  report fail "trace2-aside-fails-d-cannot-clear-r-refuses bringup"
fi

printf 'SUMMARY pass=%s fail=%s\n' "\$pass" "\$fail"
[ "\$fail" -eq 0 ]
EOS

bash "$WORK/inner.sh"
exit $?
