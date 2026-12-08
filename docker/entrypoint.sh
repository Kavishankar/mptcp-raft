#!/bin/sh
# Configure this container's MPTCP path manager, then exec the peer.
#
# PATHS lists "name=subnet-prefix" pairs. The first is the primary path (peers
# dial it); every other path's local address is announced as a `signal`
# endpoint so remote peers open an extra subflow to it.
set -eu

PATHS="${PATHS:-path_a=10.10.1. path_b=10.10.2.}"

# Flush resets the PM limits too, so limits must be set after it.
ip mptcp endpoint flush
ip mptcp limits set subflows 8 add_addr_accepted 8

: > /run/paths.env
first=1
for entry in $PATHS; do
    name="${entry%%=*}"
    prefix="${entry#*=}"
    line=$(ip -o -4 addr show | awk -v p="$prefix" 'index($4, p) == 1 {print $2, $4; exit}')
    if [ -z "$line" ]; then
        echo "entrypoint: no interface with address $prefix* for $name" >&2
        exit 1
    fi
    ifc="${line%% *}"
    addr="${line#* }"
    addr="${addr%/*}"
    echo "$name=$ifc" >> /run/paths.env
    echo "entrypoint: $name -> $ifc ($addr)"
    if [ "$first" -eq 0 ]; then
        ip mptcp endpoint add "$addr" dev "$ifc" signal
    fi
    first=0
done

ip mptcp endpoint show
# APP picks the binary: peer (heartbeat testbed, default) or raftnode.
exec "/usr/local/bin/${APP:-peer}" "$@"
