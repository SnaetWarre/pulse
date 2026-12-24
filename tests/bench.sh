#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PULSE_BIN="$ROOT/pulse"

for cmd in redis-server redis-benchmark python3 ps; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "bench.sh: missing $cmd on PATH (redis-server and redis-tools packages, or brew install redis)" >&2
    exit 1
  fi
done
if [[ ! -x "$PULSE_BIN" ]]; then
  echo "bench.sh: $PULSE_BIN is not executable (build with: blood pkg fetch && blood build pulse.main --lto thin -o pulse)" >&2
  exit 1
fi

# Requests per run with -P 16. Runs with -P 1 send a fifth as many.
N="${N:-2000000}"
RUNS="${RUNS:-3}"
if ! [[ "$N" =~ ^[1-9][0-9]*$ ]]; then
  echo "bench.sh: N must be a positive integer, got: $N" >&2
  exit 1
fi
if ! [[ "$RUNS" =~ ^[1-9][0-9]*$ ]]; then
  echo "bench.sh: RUNS must be a positive integer, got: $RUNS" >&2
  exit 1
fi

# Linux can pin the server to one CPU and the client to three others, so the client is not the limit.
# macOS can't.
PIN_SERVER=()
PIN_CLIENT=()
PINNING="not pinned"
if command -v taskset >/dev/null 2>&1; then
  read -r SERVER_CPU CLIENT_CPU < <(python3 -c 'import os; c = sorted(os.sched_getaffinity(0)); print(c[0], ",".join(map(str, c[1:4])))')
  if [[ -z "${CLIENT_CPU:-}" ]]; then
    echo "bench.sh: need at least two CPUs to pin server and client separately" >&2
    exit 1
  fi
  PIN_SERVER=(taskset -c "$SERVER_CPU")
  PIN_CLIENT=(taskset -c "$CLIENT_CPU")
  PINNING="server pinned to $SERVER_CPU, client pinned to $CLIENT_CPU"
fi

TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/pulse-bench.XXXXXX")"
RESULTS="$TMPROOT/results.tsv"
: > "$RESULTS"
SERVER_PID=""
SERVER_PORT=""

is_alive() {
  local pid="$1"
  kill -0 "$pid" 2>/dev/null || return 1
  local state
  state="$(ps -o state= -p "$pid" 2>/dev/null || true)"
  [[ -n "$state" && "$state" != Z* ]]
}

stop_server() {
  if [[ -n "${SERVER_PID:-}" ]]; then
    local pid="$SERVER_PID"
    if is_alive "$pid"; then
      kill -TERM "$pid" 2>/dev/null || true
      local i
      for ((i = 0; i < 100; i++)); do
        if ! is_alive "$pid"; then
          break
        fi
        sleep 0.05
      done
      if is_alive "$pid"; then
        kill -KILL "$pid" 2>/dev/null || true
      fi
    fi
    wait "$pid" 2>/dev/null || true
    SERVER_PID=""
    SERVER_PORT=""
  fi
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  stop_server >/dev/null 2>&1 || true
  rm -rf "$TMPROOT"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

free_port() {
  python3 - <<'PY'
import socket
bad = set(range(6379, 6391))
for _ in range(200):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    if p not in bad:
        print(p)
        raise SystemExit(0)
raise SystemExit(1)
PY
}

port_answers_ping() {
  python3 - "$1" <<'PY'
import socket, sys
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=0.3)
    s.settimeout(0.3)
    s.sendall(b"*1\r\n$4\r\nPING\r\n")
    d = s.recv(64)
    s.close()
    raise SystemExit(0 if d.startswith(b"+PONG") else 1)
except SystemExit:
    raise
except Exception:
    raise SystemExit(1)
PY
}

start_pulse() {
  local persistence="$1" dir="$2" port
  port="$(free_port)"
  mkdir -p "$dir"
  local args=(--host 127.0.0.1 --port "$port")
  if [[ "$persistence" == "aof" ]]; then
    args+=(--aof "$dir/appendonly.aof")
  fi
  ${PIN_SERVER[@]+"${PIN_SERVER[@]}"} "$PULSE_BIN" "${args[@]}" >"$dir/out" 2>"$dir/err" &
  SERVER_PID=$!
  local i
  for ((i = 0; i < 500; i++)); do
    if ! is_alive "$SERVER_PID"; then
      echo "bench.sh: pulse exited early" >&2
      cat "$dir/err" >&2 || true
      return 1
    fi
    if grep -q "pulse: ready on 127.0.0.1:$port" "$dir/err" 2>/dev/null; then
      SERVER_PORT="$port"
      return 0
    fi
    sleep 0.02
  done
  echo "bench.sh: pulse did not become ready" >&2
  cat "$dir/err" >&2 || true
  return 1
}

start_redis() {
  local persistence="$1" dir="$2" port
  port="$(free_port)"
  mkdir -p "$dir/data"
  local args=(--bind 127.0.0.1 --port "$port" --save "" --dir "$dir/data" --daemonize no)
  if [[ "$persistence" == "aof" ]]; then
    args+=(--appendonly yes --appendfsync everysec)
  else
    args+=(--appendonly no)
  fi
  ${PIN_SERVER[@]+"${PIN_SERVER[@]}"} redis-server "${args[@]}" >"$dir/out" 2>"$dir/err" &
  SERVER_PID=$!
  local i
  for ((i = 0; i < 500; i++)); do
    if ! is_alive "$SERVER_PID"; then
      echo "bench.sh: redis-server exited early" >&2
      cat "$dir/out" "$dir/err" >&2 || true
      return 1
    fi
    if port_answers_ping "$port"; then
      SERVER_PORT="$port"
      return 0
    fi
    sleep 0.02
  done
  echo "bench.sh: redis-server did not become ready" >&2
  cat "$dir/out" "$dir/err" >&2 || true
  return 1
}

run_bench() {
  local server="$1" persistence="$2" pipe="$3" cmd="$4" run="$5"
  local dir="$TMPROOT/run-${server}-${persistence}-${pipe}-${cmd}-${run}"
  mkdir -p "$dir"
  if [[ "$server" == "pulse" ]]; then
    start_pulse "$persistence" "$dir"
  else
    start_redis "$persistence" "$dir"
  fi
  local port="$SERVER_PORT"
  local csv="$dir/bench.csv"
  local n="$N"
  if [[ "$pipe" == 1 ]]; then n=$(( (N + 4) / 5 )); fi
  local fill=()
  # A fresh server is empty, so give GET keys to hit (over 99% of the 100,000) and the pops items to take.
  case "$cmd" in
    get) fill=(-n 500000 -r 100000 SET key:__rand_int__ "$(printf 'x%.0s' {1..64})") ;;
    lpop|rpop) fill=(-n "$n" -d 64 -t lpush) ;;
  esac
  if (( ${#fill[@]} )); then
    ${PIN_CLIENT[@]+"${PIN_CLIENT[@]}"} redis-benchmark --threads 3 -h 127.0.0.1 -p "$port" -c 50 -P 16 -q "${fill[@]}" >/dev/null 2>"$dir/bench.err"
  fi
  ${PIN_CLIENT[@]+"${PIN_CLIENT[@]}"} redis-benchmark --threads 3 \
    -h 127.0.0.1 -p "$port" -n "$n" -c 50 -d 64 -r 100000 \
    -P "$pipe" -t "$cmd" --csv >"$csv" 2>"$dir/bench.err"
  stop_server
  local rps p99 parsed
  parsed="$(python3 - "$csv" <<'PY'
import csv, sys
rows = list(csv.reader(open(sys.argv[1], newline="")))
if len(rows) < 2 or len(rows[1]) < 7:
    raise SystemExit("bench.sh: bad redis-benchmark CSV output: %r" % (rows,))
print(rows[1][1], rows[1][6])
PY
)"
  read -r rps p99 <<< "$parsed"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$persistence" "$pipe" "$cmd" "$server" "$run" "$rps" "$p99" >> "$RESULTS"
  rm -rf "$dir"
}

for persistence in off aof; do
  for pipe in 1 16; do
    for cmd in set get incr lpush rpush lpop rpop hset; do
      for ((run = 1; run <= RUNS; run++)); do
        run_bench pulse "$persistence" "$pipe" "$cmd" "$run"
        run_bench redis "$persistence" "$pipe" "$cmd" "$run"
      done
    done
  done
done

PULSE_VERSION="$("$PULSE_BIN" --version 2>&1 || true)"
REDIS_VERSION="$(redis-server --version 2>&1 || true)"
BENCH_VERSION="$(redis-benchmark --version 2>&1 || true)"
CPU_MODEL="$(awk -F: '/model name/ {sub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null || true)"
if [[ -z "$CPU_MODEL" ]]; then
  CPU_MODEL="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || true)"
fi
if [[ -z "$CPU_MODEL" ]]; then
  CPU_MODEL="$(uname -m)"
fi
KERNEL="$(uname -sr)"

echo "# Pulse benchmark"
echo
echo "- Pulse: $PULSE_VERSION"
echo "- Redis server: $REDIS_VERSION"
echo "- redis-benchmark: $BENCH_VERSION"
echo "- CPU: $CPU_MODEL"
echo "- Kernel: $KERNEL"
echo "- CPUs: $PINNING"
echo "- Settings: N=$N with -P 16 and N/5 with -P 1, c=50, d=64, r=100000, runs=$RUNS (median reported)"
echo "- Before GET, 500,000 random SETs fill the keys. Before LPOP and RPOP, LPUSH adds one item per pop."
echo "- Persistence: off and AOF everysec"
echo
echo "Command lines:"
echo
echo '```'
echo "./pulse --host 127.0.0.1 --port <port>"
echo "./pulse --host 127.0.0.1 --port <port> --aof <dir>/appendonly.aof"
echo "redis-server --bind 127.0.0.1 --port <port> --save \"\" --dir <dir>/data --daemonize no --appendonly no"
echo "redis-server --bind 127.0.0.1 --port <port> --save \"\" --dir <dir>/data --daemonize no --appendonly yes --appendfsync everysec"
echo "redis-benchmark --threads 3 -h 127.0.0.1 -p <port> -n <N> -c 50 -d 64 -r 100000 -P <1|16> -t <command> --csv"
echo '```'
echo
python3 - "$RESULTS" "$RUNS" <<'PY'
import statistics, sys

results_path = sys.argv[1]
runs = int(sys.argv[2])
data = {}
with open(results_path, newline="") as f:
    for line in f:
        if not line.strip():
            continue
        persistence, pipe, cmd, server, run, rps, p99 = line.rstrip("\n").split("\t")
        key = (persistence, int(pipe), cmd, server)
        data.setdefault(key, []).append((float(rps), float(p99)))

print("| Persistence | -P | Command | Pulse RPS (median) | Pulse p99 ms (median) | Redis RPS (median) | Redis p99 ms (median) |")
print("|---|---|---|---|---|---|---|")
for persistence, label in (("off", "off"), ("aof", "AOF everysec")):
    for pipe in (1, 16):
        for cmd in ("set", "get", "incr", "lpush", "rpush", "lpop", "rpop", "hset"):
            pulse = data.get((persistence, pipe, cmd, "pulse"), [])
            redis = data.get((persistence, pipe, cmd, "redis"), [])
            if len(pulse) != runs or len(redis) != runs:
                raise SystemExit(
                    f"bench.sh: incomplete results for {persistence} -P {pipe} {cmd}: "
                    f"pulse={len(pulse)} redis={len(redis)} expected={runs}"
                )
            p_rps = statistics.median(x[0] for x in pulse)
            p_p99 = statistics.median(x[1] for x in pulse)
            r_rps = statistics.median(x[0] for x in redis)
            r_p99 = statistics.median(x[1] for x in redis)
            print(
                f"| {label} | {pipe} | {cmd} | {p_rps:.2f} | {p_p99:.3f} "
                f"| {r_rps:.2f} | {r_p99:.3f} |"
            )
PY
