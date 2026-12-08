#!/bin/sh
# Shape or cut one MPTCP path on one (or all) peers.
#
# usage: pathctl.sh <peerN|all> <path_a|path_b> <action> [args]
#   delay <time> [jitter]   add latency (netem)
#   loss <pct>              random loss (netem)
#   blackhole               100% loss: silent failure, detected only by timeout
#   down | up               take the interface down/up: hard, immediate failure
#   clear                   remove netem qdisc
#   show                    print current qdisc and link state
#
# netem acts on egress only; use `all` (or run on both ends) to affect both
# directions of a path.
set -eu

[ $# -ge 3 ] || { sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

target=$1 path=$2 action=$3
shift 3
cd "$(dirname "$0")/.."

case "$action" in
    delay)     [ $# -ge 1 ] || { echo "delay needs a time" >&2; exit 2; }
               cmd="tc qdisc replace dev \$IFC root netem delay $*" ;;
    loss)      [ $# -ge 1 ] || { echo "loss needs a percentage" >&2; exit 2; }
               cmd="tc qdisc replace dev \$IFC root netem loss $1" ;;
    blackhole) cmd="tc qdisc replace dev \$IFC root netem loss 100%" ;;
    down)      cmd="ip link set dev \$IFC down" ;;
    up)        cmd="ip link set dev \$IFC up" ;;
    clear)     cmd="tc qdisc del dev \$IFC root 2>/dev/null || true" ;;
    show)      cmd="tc qdisc show dev \$IFC; ip -br link show dev \$IFC" ;;
    *)         echo "unknown action: $action" >&2; exit 2 ;;
esac

if [ "$target" = all ]; then
    peers=$(docker compose ps --services --status running)
else
    peers=$target
fi

for p in $peers; do
    docker compose exec -T "$p" sh -c "
        IFC=\$(sed -n 's/^$path=//p' /run/paths.env)
        [ -n \"\$IFC\" ] || { echo '$p: unknown path $path' >&2; exit 1; }
        $cmd
    "
    echo "$p $path: $action $*"
done
