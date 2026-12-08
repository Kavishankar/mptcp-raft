#!/bin/sh
# Show MPTCP connection and subflow state inside one peer.
# usage: inspect.sh <peerN>
set -eu
[ $# -eq 1 ] || { echo "usage: $0 <peerN>" >&2; exit 2; }
cd "$(dirname "$0")/.."

docker compose exec -T "$1" sh -c '
    echo "== paths";            cat /run/paths.env
    echo "== mptcp endpoints";  ip mptcp endpoint show
    echo "== mptcp limits";     ip mptcp limits show
    echo "== mptcp sockets";    ss -niM state established
    echo "== tcp subflows (port 7000)"
    ss -tni state established "( sport = :7000 or dport = :7000 )"
    echo "== qdiscs";           tc qdisc show | grep -v "noqueue"
    echo "== counters";         nstat -az | grep -E "MPTcpExt(MPJoin|AddAddr|RmAddr|MPFallback|MPCapable)" | awk "\$2 != 0"
'
