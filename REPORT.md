# MPTCP Testbed: Feasibility Report

**Status: ready.** Three peers in Docker Compose talk over Multipath TCP (MPTCP)
across two independent network paths. Each path can be delayed, made lossy or
cut on its own, and the effect is visible in per-connection measurements.
When one path fails, MPTCP moves traffic to the other with no reconnect. Plain
TCP on the same topology stalls under the same fault.

All results below were produced on 2026-10-25 and can be reproduced with the
commands in [§7](#7-reproduce-it).

---

## 1. Environment

| Item | Value |
|---|---|
| Host kernel | `6.6.87.2-mptcp+` (`CONFIG_MPTCP=y`, `CONFIG_NET_SCH_NETEM=y`) |
| `net.mptcp.enabled` | `1` |
| Docker / Compose | 29.1.3 / 2.40.3 |
| Peer image | Go 1.27 binary on `debian:bookworm-slim` + `iproute2` |

Containers share the host kernel, so MPTCP and netem are available inside
them. MPTCP endpoints and limits are per network namespace, so each container
configures its own.

---

## 2. Topology

```
                 path_a  10.10.1.0/24  (primary: peers dial here)
     ┌───────────────────────┬───────────────────────┬──────────────┐
     │ .11                   │ .12                   │ .13          │
 ┌───┴────┐              ┌───┴────┐              ┌───┴────┐         │
 │ peer1  │              │ peer2  │              │ peer3  │   docker bridge
 └───┬────┘              └───┬────┘              └───┬────┘         │
     │ .11                   │ .12                   │ .13          │
     └───────────────────────┴───────────────────────┴──────────────┘
                 path_b  10.10.2.0/24  (announced via ADD_ADDR)
```

Each peer has one interface on each path. The two Docker bridges share no
route, so a fault on one path cannot leak to the other.

---

## 3. How a two-path MPTCP connection forms

```
  peer1 (dialer)                                     peer2 (listener)
  10.10.1.11 / 10.10.2.11                            10.10.1.12 / 10.10.2.12

  ── subflow 1: path_a ───────────────────────────────────────────────
  SYN + MP_CAPABLE        10.10.1.11 ───────────► 10.10.1.12:7000
  SYN/ACK + MP_CAPABLE    10.10.1.11 ◄─────────── 10.10.1.12
  ACK + MP_CAPABLE        10.10.1.11 ───────────► 10.10.1.12

  ── address announcement (both directions) ──────────────────────────
  ADD_ADDR 10.10.2.12     10.10.1.11 ◄─────────── 10.10.1.12
  ADD_ADDR 10.10.2.11     10.10.1.11 ───────────► 10.10.1.12

  ── subflow 2: path_b ───────────────────────────────────────────────
  SYN + MP_JOIN           10.10.2.11 ───────────► 10.10.2.12:7000
  SYN/ACK + MP_JOIN       10.10.2.11 ◄─────────── 10.10.2.12
  ACK + MP_JOIN           10.10.2.11 ───────────► 10.10.2.12

  Result: one MPTCP connection = 2 TCP subflows, one per path.
```

What makes this work (`docker/entrypoint.sh`, `docker-compose.yml`):

- Compose grants `NET_ADMIN` and sets `net.mptcp.enabled=1` per container.
- The entrypoint finds each path's interface by subnet, since Docker does not
  guarantee eth0/eth1 order. It records the mapping in `/run/paths.env`.
- It runs `ip mptcp endpoint flush`, then
  `ip mptcp limits set subflows 8 add_addr_accepted 8`. The order matters:
  flush resets the limits, and with `add_addr_accepted 0` peers silently
  ignore each other's ADD_ADDR.
- It adds the path_b address as a `signal` endpoint. A `subflow` endpoint is
  not used because it would try 10.10.2.x → 10.10.1.y, which has no route.
- The Go peer requests MPTCP with `SetMultipathTCP(true)` on both listener
  and dialer. It checks `(*net.TCPConn).MultipathTCP()` on every connection,
  so a silent fallback to TCP would show up in the logs.

---

## 4. The observable test stack

```
 ┌──────────────────────── host ────────────────────────────────┐
 │                                                              │
 │  make scenario-*  ──► scripts/scenario.sh                    │
 │                         │ inject fault, wait, collect stats  │
 │                         ▼                                    │
 │  scripts/pathctl.sh ── docker compose exec ──┐               │
 │  (delay | loss | blackhole | down | up |     │               │
 │   clear | show)                              │               │
 │                                              ▼               │
 │   ┌─────────────── peerN container ──────────────────────┐   │
 │   │  tc netem / ip link   on  eth(path_a) | eth(path_b)  │   │
 │   │                                                      │   │
 │   │  peer binary                                         │   │
 │   │   ├─ Pinger ×2: ping every 100 ms ──► remote Echo    │   │
 │   │   ├─ Echo: returns pongs                             │   │
 │   │   └─ stats line per peer per second (JSON stdout)    │   │
 │   └──────────────────────────────────────────────────────┘   │
 │                                              │               │
 │  make logs / scenario output ◄───────────────┘               │
 │  make inspect ──► ss -M, ss -ti, ip mptcp, tc, nstat         │
 └──────────────────────────────────────────────────────────────┘
```

| Component | Purpose |
|---|---|
| `scripts/pathctl.sh <peer\|all> <path> <action>` | Fault injection on one path. netem shapes egress only, so `all` covers both directions. |
| `scripts/scenario.sh` / `make scenario-*` | Five canned scenarios. Paths reset on exit. |
| `scripts/inspect.sh` / `make inspect` | Kernel view: endpoints, limits, MPTCP sockets, subflows, qdiscs, MPTCP counters. |
| Heartbeat `stats` log | Per peer, per second: `mptcp`, `reconnects`, `outstanding`, `pongs`, `max_gap_ms`, `rtt_p50_ms`, `rtt_max_ms`. |
| `make up` / `make up-tcp` | Same topology with MPTCP, or plain TCP as the baseline. |

---

## 5. Evidence

### 5.1 MPTCP is negotiated on every connection

peer1's log after `make up`:

```
listening  addr=[::]:7000          mptcp_requested=true
connected  peer=peer2  local=10.10.1.11:43978  mptcp=true
connected  peer=peer3  local=10.10.1.11:53974  mptcp=true
accepted   remote=10.10.1.13:38288             mptcp=true
accepted   remote=10.10.1.12:57244             mptcp=true
```

`ss -M` in peer1 lists 4 MPTCP sockets: 2 outbound and 2 inbound.

### 5.2 Every connection has one subflow per path

TCP subflows on port 7000 in peer1 (`ss -tn`):

```
 local                     remote                 path    MPTCP connection
 10.10.1.11:43978   ->  10.10.1.12:7000          path_a   peer1→peer2
 10.10.2.11:58015   ->  10.10.2.12:7000          path_b   peer1→peer2
 10.10.1.11:53974   ->  10.10.1.13:7000          path_a   peer1→peer3
 10.10.2.11:60545   ->  10.10.2.13:7000          path_b   peer1→peer3
 10.10.1.11:7000    <-  10.10.1.12:57244         path_a   peer2→peer1
 10.10.2.11:7000    <-  10.10.2.12:57209         path_b   peer2→peer1
 10.10.1.11:7000    <-  10.10.1.13:38288         path_a   peer3→peer1
 10.10.2.11:7000    <-  10.10.2.13:57107         path_b   peer3→peer1
```

That is 4 connections × 2 subflows = 8 subflows. In `ss -ti`, path_a
subflows carry flag `M` (MP_CAPABLE) and path_b subflows carry flag `J`
(MP_JOIN).

### 5.3 Kernel counters confirm the protocol exchange

`nstat` in peer1 (non-zero values, plus fallback/failure counters):

```
MPTcpExtMPCapableSYNTX        3    MPTcpExtMPJoinSynRx              2
MPTcpExtMPCapableSYNRX        2    MPTcpExtMPJoinSynAckRx           2
MPTcpExtMPCapableSYNACKRX     2    MPTcpExtMPJoinAckRx              2
MPTcpExtMPCapableACKRX        2    MPTcpExtAddAddr                  4
MPTcpExtMPCapableFallbackACK  0    MPTcpExtAddAddrTx                4
MPTcpExtMPCapableFallbackSYNACK 0  MPTcpExtMPJoinSynAckHMacFailure  0
```

There were no fallbacks, no join HMAC failures and no dropped ADD_ADDRs.

### 5.4 Each path can be controlled independently

`pathctl.sh all <path> delay 200ms`, peer1 → peer2, 9 one-second windows:

| Delayed path | RTT p50 | RTT max | Interpretation |
|---|---|---|---|
| none | ~1 ms | ~1–2 ms | baseline |
| path_b | 0.5–2.3 ms | ≤ 3.3 ms | unaffected: traffic stays on path_a |
| path_a | 201–209 ms | 401–409 ms | affected: path_a carries traffic |

Delaying one path changes RTT and delaying the other does not, so the paths
are separately controllable.

### 5.5 Failover: MPTCP vs plain TCP

`max_gap_ms` is the longest time between two consecutive pongs. Pings go
out every 100 ms, so 100 ms means healthy.

| Scenario (fault on peer1) | MPTCP | Plain TCP (`make up-tcp`) |
|---|---|---|
| `blackhole` path_a (100% loss) | one gap of **~305 ms**, then normal RTT over path_b | **stalled**: 0 pongs for the whole 10 s window |
| `linkdown` path_a (interface down) | one gap of **~509 ms**, then normal RTT over path_b | **stalled**: 0 pongs for the whole 10 s window |
| `partition` (both paths blackholed 10 s, then restored) | 0 pongs for 10 s; recovered ~3 s after restore, ~13.3 s total gap | — (not run) |
| Reconnects | **0 in every scenario** | 0 (connection hangs instead) |

Timeline for a path_a blackhole on peer1, one column per 100 ms ping slot:

```
                 fault at t0
                     ▼
MPTCP   pongs  ●●●●●●●●●··●●●●●●●●●●●●●●●●●●●●●●●●●●●  ~300 ms gap, continues on path_b
TCP     pongs  ●●●●●●●●●···································  no pongs until the path returns
               └──── 1 s ────┘
```

The partition scenario shows that unacknowledged data is not lost. After
recovery, all 138 queued pongs arrived in one burst over the same MPTCP
connection, and `outstanding` dropped from 129 to 1.

---

## 6. Feasibility checklist

| # | Criterion | Result | Evidence |
|---|---|---|---|
| 1 | Peers start and negotiate MPTCP (no fallback) | ✅ Pass | §5.1, §5.3 |
| 2 | Two subflows per connection, one per path | ✅ Pass | §5.2, MPJoin counters §5.3 |
| 3 | Delay on one path is independent of the other | ✅ Pass | §5.4 |
| 4 | Single-path silent failure: traffic continues, no reconnect | ✅ Pass (~300 ms gap) | §5.5 |
| 5 | Full partition is observable and recovers on `clear` | ✅ Pass | §5.5 |
| 6 | Hard link-down compared with blackhole | ✅ Pass (~500 ms gap) | §5.5 |
| 7 | Scenarios scripted and repeatable | ✅ Pass | `make scenario-*`; same behaviour over two sessions |
| — | Plain-TCP baseline differs from MPTCP | ✅ Confirmed | §5.5 |

---

## 7. Reproduce it

```sh
make up                       # build + start 3 peers with MPTCP
make inspect PEER=peer1       # §5.2/§5.3: expect 8 subflows (4 on 10.10.1.x, 4 on 10.10.2.x),
                              #   non-zero MPJoin*/AddAddr*, zero Fallback counters
docker compose logs peer1 | grep connected     # §5.1: expect "mptcp":true

make scenario-delay-b         # §5.4: rtt_p50 stays ~1–2 ms
make scenario-delay-a         # §5.4: rtt_p50 ~200 ms
make scenario-blackhole       # §5.5: one window with max_gap_ms ~300, reconnects=0
make scenario-linkdown        # §5.5: one window with max_gap_ms ~500, reconnects=0
make scenario-partition       # §5.5: pongs=0 for ~10 s, then recovery, reconnects=0

make up-tcp                   # baseline: same topology, MPTCP off ("mptcp":false)
make scenario-blackhole       # §5.5: pongs=0 for the whole window (stall)

make down
```

Each scenario prints one line per second:
`time mptcp reconnects outstanding pongs max_gap_ms rtt_p50 rtt_max`.

---

## 8. Readiness for Raft, and known limits

**Ready now:**

- MPTCP transport package (`internal/transport`). `Layer` is a
  `net.Listener` plus `Dial(addr, timeout)`, the shape of
  `hashicorp/raft`'s `StreamLayer`.
- Per-path fault injection, scripted scenarios and an MPTCP/TCP switch.
- Kernel-level and application-level observation.

**Still needed for Raft experiments (stage 2, not started):**

- **A small adapter.** raft's `Dial` takes `raft.ServerAddress`, so `Layer`
  needs a wrapper. The two have not been compiled together yet.
- **Raft metrics.** Leader changes, election count and commit latency are not
  collected yet. The heartbeat traffic is a stand-in, not Raft's mix of
  heartbeats, log replication and snapshots.

**Caveats to keep in mind:**

- **The scheduler keeps using a slow path.** When path_a was delayed but not
  dead (§5.4), MPTCP's default scheduler kept sending traffic on it instead of
  moving to path_b. MPTCP masks path *failure*, but not path *slowness*.
- **Raft reconnects more than the heartbeat does.** raft pools connections and
  re-dials after errors. A new connection only gets its path_b subflow after
  the join handshake, so failover may differ from §5.5 for fresh connections.
- **One run per scenario, one kernel.** The timings are indicative. Make
  quantitative claims only after repeated runs with spread reported.
