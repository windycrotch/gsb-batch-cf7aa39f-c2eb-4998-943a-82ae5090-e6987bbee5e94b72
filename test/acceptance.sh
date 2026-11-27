#!/usr/bin/env bash
# End-to-end acceptance tests for fault-tolerant distributed rendering.
#
# Scenario A: start 3 agents + 1 master, kill one agent mid-render, and assert
#             the final PNG covers every pixel with no out-of-patch writes.
# Scenario B: kill every agent mid-render and assert the master exits non-zero
#             with a readable error and leaves no partial PNG behind.
# Scenario C: send two render requests to one agent on the same connection;
#             the second must be rejected with both operation ids, only one
#             render runs, and a request after completion is accepted again.
# Scenario D: freeze one agent (connection open, no frames) and assert the
#             master detects the heartbeat timeout and reassigns its patch.
#
# Usage: bash test/acceptance.sh
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TESTDIR="$ROOT/test"
BINDIR="$TESTDIR/bin"
LOGDIR="$TESTDIR/logs"
PORTS=(9190 9191 9192)

# Windows emits .exe binaries; honour either layout.
EXE=""
if [[ -x "$BINDIR/agent.exe" ]]; then EXE=".exe"; fi
AGENT_BIN="$BINDIR/agent$EXE"
MASTER_BIN="$BINDIR/master$EXE"
VERIFY_BIN="$BINDIR/verify-png$EXE"
DUP_BIN="$BINDIR/duplicate-client$EXE"

PASS=0
FAIL=0

log()  { printf '\n=== %s ===\n' "$*"; }
ok()   { printf 'PASS: %s\n' "$*"; PASS=$((PASS+1)); }
bad()  { printf 'FAIL: %s\n' "$*"; FAIL=$((FAIL+1)); }

stop_pid() {
  # Portable hard-stop: PowerShell on Windows, plain kill elsewhere.
  local pid="$1"
  if command -v powershell >/dev/null 2>&1; then
    powershell -Command "Stop-Process -Id $pid -Force -ErrorAction SilentlyContinue" >/dev/null 2>&1
  else
    kill -9 "$pid" 2>/dev/null || true
  fi
}

port_pid() {
  netstat -ano | grep "127.0.0.1:$1 .*LISTENING" | awk '{print $5}' | head -1
}

cleanup() {
  for port in "${PORTS[@]}"; do
    local pid; pid="$(port_pid "$port")"
    [[ -n "$pid" ]] && stop_pid "$pid"
  done
  [[ -n "${MASTER_PID:-}" ]] && stop_pid "$MASTER_PID"
}
trap cleanup EXIT

wait_port() {
  local port="$1" tries=60
  while (( tries-- > 0 )); do
    if curl -fsS "http://localhost:$port/status" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

# Launch the master in a subshell that records its real exit code in RC_FILE,
# then block until the process disappears. Git-Bash $! is an MSYS pid, so
# liveness is detected by process name rather than kill -0.
RC_FILE=""
start_master() {
  local spec="$1" logfile="$2" extra_env="${3:-}"
  RC_FILE="$LOGDIR/$(basename "$logfile" .log).rc"
  rm -f "$RC_FILE"
  (
    cd "$ROOT"
    if [[ -n "$extra_env" ]]; then eval "export $extra_env"; fi
    "$MASTER_BIN" --spec="$spec" --agents="$TESTDIR/agents_a.json" \
      >"$logfile" 2>&1
    echo "$?" >"$RC_FILE"
  ) &
  MASTER_PID=$!
}

wait_master_exit() {
  local tries=400
  while (( tries-- > 0 )); do
    if command -v powershell >/dev/null 2>&1; then
      powershell -Command "Get-Process master* -ErrorAction SilentlyContinue" | grep -q master || break
    else
      kill -0 "$MASTER_PID" 2>/dev/null || break
    fi
    sleep 0.5
  done
  # Give the subshell a moment to flush the exit-code file.
  for _ in $(seq 1 20); do [[ -f "$RC_FILE" ]] && break; sleep 0.25; done
  if [[ -f "$RC_FILE" ]]; then cat "$RC_FILE"; else echo 255; fi
}

# start_agents FREEZE_PORT (only the agent on FREEZE_PORT freezes, if set).
start_agents() {
  local freeze_port="${1:-}"
  local port
  for port in "${PORTS[@]}"; do
    if [[ "$port" == "$freeze_port" ]]; then
      GOTRACER_FREEZE_AFTER=600ms "$AGENT_BIN" --addr="localhost:$port" >"$LOGDIR/agent-$port.log" 2>&1 &
    else
      "$AGENT_BIN" --addr="localhost:$port" >"$LOGDIR/agent-$port.log" 2>&1 &
    fi
    wait_port "$port" || { echo "agent on $port never came up"; return 1; }
  done
}

kill_agent_port() {
  local port="$1" pid
  pid="$(port_pid "$port")"
  [[ -n "$pid" ]] && stop_pid "$pid"
  echo "killed agent on port $port (pid ${pid:-none})"
}

mkdir -p "$BINDIR" "$LOGDIR" "$TESTDIR/out"

log "building binaries"
( cd "$ROOT" && go build -o "$BINDIR/agent" ./net/agent ) || exit 1
( cd "$ROOT" && go build -o "$BINDIR/master" ./net/master ) || exit 1
( cd "$ROOT" && go build -o "$BINDIR/verify-png" ./test/harness/verifypng ) || exit 1
( cd "$ROOT" && go build -o "$BINDIR/duplicate-client" ./test/harness/duplicateclient ) || exit 1

printf '%s\n' '["localhost:9190","localhost:9191","localhost:9192"]' > "$TESTDIR/agents_a.json"

# ---------------------------------------------------------------------------
log "Scenario A: one agent dies mid-render, image must still be complete"
rm -f "$TESTDIR/out/kill_one.png"
start_agents || exit 1

start_master "$TESTDIR/spec_kill_one.json" "$LOGDIR/master-a.log"

# Wait until all three patches are dispatched so the kill lands mid-render.
for _ in $(seq 1 50); do
  [[ "$(grep -c 'Assigned patch' "$LOGDIR/master-a.log" 2>/dev/null)" == "3" ]] && break
  sleep 0.2
done
sleep 0.5
kill_agent_port 9191

MASTER_RC="$(wait_master_exit)"
MASTER_PID=""
cleanup

if (( MASTER_RC == 0 )); then ok "master exited zero after agent loss"; else bad "master exit code $MASTER_RC"; fi
if [[ -f "$TESTDIR/out/kill_one.png" ]]; then ok "PNG was produced"; else bad "no PNG produced"; fi
if "$VERIFY_BIN" "$TESTDIR/out/kill_one.png" 45000 >>"$LOGDIR/master-a.log" 2>&1; then
  ok "all 45000 pixels covered"
else
  bad "pixel coverage check failed (see $LOGDIR/master-a.log)"
fi
if grep -q "Requeuing patch" "$LOGDIR/master-a.log"; then
  ok "lost patch was reassigned to a live agent"
else
  bad "no patch reassignment found in master log"
fi
if grep -q "outside its patch" "$LOGDIR/master-a.log"; then
  bad "agent wrote a pixel outside its assigned patch"
else
  ok "every pixel stayed within its owning patch (no concurrent write conflict)"
fi

# ---------------------------------------------------------------------------
log "Scenario B: all agents die mid-render, master must fail without partial PNG"
rm -f "$TESTDIR/out/kill_all.png"
start_agents || exit 1

start_master "$TESTDIR/spec_kill_all.json" "$LOGDIR/master-b.log"
for _ in $(seq 1 50); do
  [[ "$(grep -c 'Assigned patch' "$LOGDIR/master-b.log" 2>/dev/null)" == "3" ]] && break
  sleep 0.2
done
sleep 0.5
for port in "${PORTS[@]}"; do kill_agent_port "$port"; done

MASTER_RC="$(wait_master_exit)"
MASTER_PID=""

if (( MASTER_RC != 0 )); then ok "master exited non-zero ($MASTER_RC) when all agents failed"; else bad "master exited zero"; fi
if grep -Eq "all agents have failed|Render failed" "$LOGDIR/master-b.log"; then
  ok "readable failure error logged"
else
  bad "expected failure message in master log"
fi
if [[ -f "$TESTDIR/out/kill_all.png" ]]; then
  bad "partial PNG was generated"
else
  ok "no partial PNG left behind"
fi
cleanup

# ---------------------------------------------------------------------------
log "Scenario C: duplicate render request on one agent"
start_agents || exit 1

(
  cd "$ROOT"
  "$DUP_BIN" --agent="localhost:9190" --spec="$TESTDIR/spec_duplicate.json"
) | tee "$LOGDIR/duplicate.log"
DUP_RC=${PIPESTATUS[0]}

if (( DUP_RC == 0 )); then
  ok "duplicate request rejected and later request accepted"
else
  bad "duplicate-client checks failed"
fi

sleep 1
STATUS=$(curl -fsS "http://localhost:9190/status" || echo '{}')
if grep -q '"Available":true' <<<"$STATUS"; then
  ok "agent returned to available state"
else
  bad "agent did not become available: $STATUS"
fi
cleanup

# ---------------------------------------------------------------------------
log "Scenario D: unresponsive (frozen) agent detected via heartbeat"
rm -f "$TESTDIR/out/kill_one.png"
start_agents 9191 || exit 1

start_master "$TESTDIR/spec_kill_one.json" "$LOGDIR/master-d.log" "GOTRACER_PONG_WAIT=3s"
for _ in $(seq 1 50); do
  [[ "$(grep -c 'Assigned patch' "$LOGDIR/master-d.log" 2>/dev/null)" == "3" ]] && break
  sleep 0.2
done

MASTER_RC="$(wait_master_exit)"
MASTER_PID=""
cleanup

if (( MASTER_RC == 0 )); then ok "master survived the heartbeat failure"; else bad "master exit code $MASTER_RC"; fi
if grep -q "heartbeat timeout" "$LOGDIR/master-d.log"; then
  ok "frozen agent detected by heartbeat timeout"
else
  bad "no heartbeat timeout recorded"
fi
if grep -q "Requeuing patch" "$LOGDIR/master-d.log"; then
  ok "timed-out agent's patch was reassigned"
else
  bad "patch not reassigned after heartbeat timeout"
fi
if "$VERIFY_BIN" "$TESTDIR/out/kill_one.png" 45000 >>"$LOGDIR/master-d.log" 2>&1; then
  ok "all 45000 pixels covered after failover"
else
  bad "pixel coverage check failed (see $LOGDIR/master-d.log)"
fi

# ---------------------------------------------------------------------------
printf '\n==============================\n'
printf 'Acceptance summary: %d passed, %d failed\n' "$PASS" "$FAIL"
if (( FAIL > 0 )); then
  echo "Logs are in $LOGDIR"
  exit 1
fi
echo "All acceptance checks passed."
