#!/bin/sh
# Run a canned path-fault scenario and print peer1's view of peer2.
# usage: scenario.sh <delay-a|delay-b|blackhole|partition|linkdown>
set -eu
cd "$(dirname "$0")/.."
ctl=scripts/pathctl.sh

# stats <seconds>: compact peer1->peer2 stats lines from the last N seconds.
stats() {
    docker compose logs --since "${1}s" --no-log-prefix peer1 \
        | grep '"msg":"stats"' | grep '"peer":"peer2"' \
        | sed -E 's/.*"time":"[^T]*T([0-9:]{8})[^"]*".*"mptcp":([a-z]+).*"reconnects":([0-9]+).*"outstanding":([0-9]+).*"pongs":([0-9]+).*"max_gap_ms":([0-9.]+)(.*"rtt_p50_ms":([0-9.]+).*"rtt_max_ms":([0-9.]+))?.*/\1 mptcp=\2 reconnects=\3 outstanding=\4 pongs=\5 max_gap_ms=\6 rtt_p50=\8 rtt_max=\9/'
}

reset() { for p in path_a path_b; do $ctl all $p clear >/dev/null; $ctl all $p up >/dev/null; done; }
trap reset EXIT
reset

case "${1:-}" in
    delay-a)   $ctl all path_a delay 200ms; sleep 10; stats 9 ;;
    delay-b)   $ctl all path_b delay 200ms; sleep 10; stats 9 ;;
    blackhole) $ctl peer1 path_a blackhole; sleep 10; stats 11 ;;
    linkdown)  $ctl peer1 path_a down;      sleep 10; stats 11 ;;
    partition)
        $ctl peer1 path_a blackhole; $ctl peer1 path_b blackhole; sleep 10
        $ctl peer1 path_a clear;     $ctl peer1 path_b clear;     sleep 15
        stats 26 ;;
    *) echo "usage: $0 <delay-a|delay-b|blackhole|partition|linkdown>" >&2; exit 2 ;;
esac
