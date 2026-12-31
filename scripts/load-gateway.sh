#!/usr/bin/env bash
# load-gateway.sh: put simulated clients on hw-client-gateway and print what it costs.
#
# Usage: scripts/load-gateway.sh [clients...]       for example: scripts/load-gateway.sh 200 500
#
# Starts hw-core, hw-adapter-sim and hw-client-gateway afresh for each number of clients, on
# this computer only and with simulated data. Build them first:
#   cargo build --release -p hw-core -p hw-adapter-sim -p hw-client-gateway -p hw-gateway-load
#
# Settings, as environment variables:
#   BIN          directory of the programs                       (target/release)
#   GATEWAY      the gateway to test, to compare two versions    ($BIN/hw-client-gateway)
#   INSTRUMENTS  simulated instruments                           (200)
#   RATE         updates of each instrument in a second, well above 2  (20)
#   SECONDS_RUN  length of the measurement                       (20)
#   MIX          normal, live, stuck or idle                     (normal)
#   USERS        users with rules in an access file, an even number; the rules change once in the middle  (0: none)
#   PRIVATE      private instruments of each user, needs USERS   (0: no private data)
#   TARGET       gateway, or hub for clients on hw-core itself   (gateway)
#   GATEWAY_ARGS more arguments for the gateway, such as --fast-for *, without quotes inside
#   MAX_DELAY    milliseconds that 99 of 100 values, books and trades may wait  (500)
#   MAX_SLOW_DELAY  the same for values and books of slow clients  (1.5 times what their lines need)
#   PORT         the first of three free ports                   (17600)

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

BIN=${BIN:-target/release}
GATEWAY=${GATEWAY:-$BIN/hw-client-gateway}
INSTRUMENTS=${INSTRUMENTS:-200}
RATE=${RATE:-20}
SECONDS_RUN=${SECONDS_RUN:-20}
MIX=${MIX:-normal}
USERS=${USERS:-0}
PRIVATE=${PRIVATE:-0}
TARGET=${TARGET:-gateway}
PORT=${PORT:-17600}
MAX_DELAY=${MAX_DELAY:-500}
MAX_SLOW_DELAY=${MAX_SLOW_DELAY:-}
HUB=127.0.0.1:$PORT
WS=127.0.0.1:$((PORT + 1))
ADMIN=127.0.0.1:$((PORT + 2))

[ $# -gt 0 ] || set -- 500
size=(--instruments "$INSTRUMENTS" --users "$USERS" --private "$PRIVATE")

stop() {
    # Only what this script started.
    if [ -n "${pids:-}" ]; then
        # shellcheck disable=SC2086
        kill $pids 2>/dev/null || true
        # shellcheck disable=SC2086
        wait $pids 2>/dev/null || true
    fi
    pids=""
    [ -z "${dir:-}" ] || rm -rf "$dir"
    dir=""
}
trap stop EXIT
trap 'exit 130' INT TERM

wait_until() {
    local what=$1
    shift
    for _ in $(seq 200); do
        if "$@" >/dev/null 2>&1; then return; fi
        sleep 0.1
    done
    echo "$what did not start; its log:" >&2
    tail -n 20 "$dir"/*.log >&2
    exit 1
}

failed=0
for clients in "$@"; do
    needed=$((clients * 3 + 200))
    if [ "$(ulimit -n)" != unlimited ] && [ "$(ulimit -n)" -lt "$needed" ]; then
        ulimit -n "$needed"
    fi
    dir=$(mktemp -d "${TMPDIR:-/tmp}/hw-load.XXXXXX")
    pids=""
    rbac='mode = "open"'
    gateway_args=(--allow-anonymous)
    printf 'gateway\n' >"$dir/gateway.token"
    if [ "$USERS" -gt 0 ]; then
        "$BIN/hw-gateway-load" access "${size[@]}" --dir "$dir"
        rbac="mode = \"enforced\"
access_file = \"$dir/access.toml\""
        gateway_args=(--access-file "$dir/access.toml")
    fi
    if [ "$PRIVATE" -gt 0 ]; then
        gateway_args+=(--private-data)
        # An older gateway, to compare with, has no such limits.
        if "$GATEWAY" --help | grep -c -- --max-private-clients >/dev/null; then
            gateway_args+=(--max-private-clients 100000 --max-private-clients-per-user 100000)
        fi
    fi
    cat >"$dir/core.toml" <<T
[node]
name = "load"
instrument_capacity = 65536
snapshot_dir = "$dir/snap"
[runtime]
[gateway]
tcp = "$HUB"
max_sessions = $((clients + 100))
[rbac]
$rbac
[[adapters]]
name = "sim"
source_id = 99
shm_path = "$dir/sim.ring"
capacity = 65536
T
    "$BIN/hw-core" --config "$dir/core.toml" >"$dir/core.log" 2>&1 &
    pids="$!"
    watch=(--watch "hub=$!")
    wait_until hw-core test -e "$dir/sim.ring"
    "$BIN/hw-adapter-sim" --shm "$dir/sim.ring" --rate-hz "$RATE" \
        --symbols "$("$BIN/hw-gateway-load" symbols "${size[@]}")" >"$dir/sim.log" 2>&1 &
    pids="$pids $!"
    source=$!
    target=(--addr "$HUB" --tcp)
    if [ "$TARGET" = gateway ]; then
        # Words, but no file names for a `*`.
        read -ra more <<<"${GATEWAY_ARGS:-}"
        "$GATEWAY" --hub "$HUB" --hub-token-file "$dir/gateway.token" --bind "$WS" \
            --admin-bind "$ADMIN" --max-clients-per-address 100000 --max-clients 100000 \
            "${gateway_args[@]}" ${more[@]+"${more[@]}"} >"$dir/gateway.log" 2>&1 &
        pids="$pids $!"
        watch+=(--watch "gateway=$!")
        target=(--addr "$WS")
        wait_until hw-client-gateway curl -sf "http://$ADMIN/readyz"
    fi
    change=()
    slow=()
    if [ -n "$MAX_SLOW_DELAY" ]; then
        slow=(--max-slow-delay "$MAX_SLOW_DELAY")
    fi
    if [ "$USERS" -gt 0 ]; then
        change=(--change-access "$dir")
    fi
    echo "TEST target=$TARGET clients=$clients mix=$MIX instruments=$INSTRUMENTS rate=$RATE users=$USERS private=$PRIVATE seconds=$SECONDS_RUN load=$(uptime | sed 's/.*averages*: //')"
    "$BIN/hw-gateway-load" run "${size[@]}" "${target[@]}" --clients "$clients" --mix "$MIX" \
        --hub "$HUB" --source "$source" --rate "$RATE" --max-delay "$MAX_DELAY" \
        --seconds "$SECONDS_RUN" ${change[@]+"${change[@]}"} ${slow[@]+"${slow[@]}"} "${watch[@]}" || failed=1
    if [ "$TARGET" = gateway ]; then
        curl -sf "http://$ADMIN/metrics" | grep -E '^hw_client_gateway_(ring_overruns|lost_trades|connections_closed|hub_losses|private)' |
            sed 's/^hw_client_gateway_/METRIC /'
    fi
    stop
done
exit "$failed"
