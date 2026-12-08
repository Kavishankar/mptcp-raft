# mptcp-dist-sys

A Docker Compose testbed in which three peers talk over MPTCP across two
independent network paths, and each path can be delayed, made lossy, or cut
on its own. It is the base for measuring how Raft/Paxos behave when individual
paths degrade.

Requires a Linux host kernel with `CONFIG_MPTCP` and `CONFIG_NET_SCH_NETEM`
(containers share the host kernel).

## Topology

| | path_a (10.10.1.0/24) | path_b (10.10.2.0/24) |
|---|---|---|
| peer1 | 10.10.1.11 | 10.10.2.11 |
| peer2 | 10.10.1.12 | 10.10.2.12 |
| peer3 | 10.10.1.13 | 10.10.2.13 |

Peers dial each other on path_a. Each container announces its path_b address
as a `signal` endpoint, so the remote side opens a second subflow over path_b.

Every peer pings every other peer every 100 ms on its own connection and logs a
JSON `stats` line per peer each second: `mptcp`, `reconnects`, `outstanding`
pings, `pongs`, `max_gap_ms` (longest pong-to-pong gap), and RTT p50/max.

## Usage

```sh
make up                 # build and start (MPTCP)
make up-tcp             # same topology, plain TCP baseline
make inspect PEER=peer1 # endpoints, subflows, qdiscs, MPTCP counters
make logs
make down
```

Shape a path by hand:

```sh
scripts/pathctl.sh <peerN|all> <path_a|path_b> <action> [args]
#   delay <time> [jitter] | loss <pct> | blackhole | down | up | clear | show
```

netem only shapes egress, so use `all` (or both endpoints) to affect both
directions.

Canned scenarios print peer1's view of peer2 and reset all paths on exit:

```sh
make scenario-delay-a    # 200 ms on path_a, all peers
make scenario-delay-b    # 200 ms on path_b, all peers
make scenario-blackhole  # 100% loss on peer1 path_a
make scenario-linkdown   # peer1 path_a interface down
make scenario-partition  # blackhole both paths on peer1 for 10 s, then restore
```

## Results (MPTCP, one run)

| Scenario | Effect on peer1 → peer2 | Reconnects |
|---|---|---|
| delay-b | RTT stays ~1–2 ms: traffic stays on path_a | 0 |
| delay-a | RTT p50 ~200 ms, max ~400 ms: the default scheduler keeps using the delayed path | 0 |
| blackhole | one gap of ~300 ms, then normal RTT over path_b | 0 |
| linkdown | one gap of ~500 ms, then normal RTT over path_b | 0 |
| partition | pongs stop for 10 s; ~3 s after restore (RTO backoff) all queued pongs arrive (~13 s gap) | 0 |

With `make up-tcp`, a path_a blackhole stalls the connection until the path
is restored, so a single-path failure becomes a full partition.

## Layout

- `cmd/peer` – heartbeat node
- `internal/transport` – MPTCP listener/dialer; `Layer` matches
  `hashicorp/raft`'s `StreamLayer` for stage 2
- `internal/heartbeat` – pinger and echo handler
- `docker/` – image and entrypoint (MPTCP endpoint/limit setup)
- `scripts/` – `pathctl.sh`, `inspect.sh`, `scenario.sh`
