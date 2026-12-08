// Command raftnode runs one Raft server with a KV state machine over the
// MPTCP (or plain TCP) transport. While it is the leader, a built-in writer
// submits a steady stream of writes and logs each one's commit latency.
//
// Every event is a JSON line on stdout; the experiment analysis reads them.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"mptcp-dist-sys/internal/kv"
	"mptcp-dist-sys/internal/monoclock"
	"mptcp-dist-sys/internal/raft"
	"mptcp-dist-sys/internal/transport"
)

func main() {
	id := flag.String("id", "", "this node's ID")
	listen := flag.String("listen", ":7000", "listen address")
	peers := flag.String("peers", "", "comma-separated id=host:port for the other members")
	self := flag.String("addr", "", "this node's advertised host:port")
	mptcp := flag.Bool("mptcp", true, "request MPTCP (false = plain TCP)")
	data := flag.String("data", "/data", "storage directory")
	electMin := flag.Duration("elect-min", 150*time.Millisecond, "minimum election timeout")
	electMax := flag.Duration("elect-max", 300*time.Millisecond, "maximum election timeout")
	heartbeat := flag.Duration("heartbeat", 0, "heartbeat interval (default elect-min/3)")
	rpcTimeout := flag.Duration("rpc-timeout", 500*time.Millisecond, "per-RPC timeout")
	redialAfter := flag.Int("redial-after", 3, "redial after this many consecutive RPC timeouts")
	snapEvery := flag.Uint64("snapshot-every", 1000, "snapshot after this many applied entries (0 = off)")
	writeRate := flag.Float64("write-rate", 20, "writes per second while leader (0 = off)")
	flag.Parse()

	if *heartbeat == 0 {
		*heartbeat = *electMin / 3
	}
	// Every record carries "mono" (CLOCK_MONOTONIC s): the wall clock here is
	// stepped, so the analysis measures intervals with mono only.
	log := slog.New(monoclock.Handler{Handler: slog.NewJSONHandler(os.Stdout, nil)}).With("node", *id)

	members := raft.Membership{*id: *self}
	for spec := range strings.SplitSeq(*peers, ",") {
		if spec == "" {
			continue
		}
		name, addr, ok := strings.Cut(spec, "=")
		if !ok {
			fatal(log, "bad peer spec", fmt.Errorf("%q", spec))
		}
		members[name] = addr
	}

	layer, err := transport.Listen(*listen, *mptcp)
	if err != nil {
		fatal(log, "listen", err)
	}
	store, err := raft.NewFileStorage(*data)
	if err != nil {
		fatal(log, "storage", err)
	}
	log.Info("config", "mptcp_requested", *mptcp, "elect_min_ms", ms(*electMin),
		"elect_max_ms", ms(*electMax), "heartbeat_ms", ms(*heartbeat),
		"rpc_timeout_ms", ms(*rpcTimeout), "redial_after", *redialAfter,
		"snapshot_every", *snapEvery, "write_rate", *writeRate)

	w := &writer{log: log, pending: map[uint64]pendingWrite{}}
	fsm := kv.New()
	node, err := raft.New(raft.Options{
		ID: *id, Peers: members,
		ElectionMin: *electMin, ElectionMax: *electMax, Heartbeat: *heartbeat,
		SnapshotEvery: *snapEvery,
		Storage:       store,
		Transport: &raft.RPCTransport{
			Dial: layer.Dial, IsMPTCP: transport.IsMPTCP,
			Timeout: *rpcTimeout, RedialAfter: *redialAfter, Log: log,
		},
		FSM:     fsm,
		OnApply: w.onApply,
		Log:     log,
	})
	if err != nil {
		fatal(log, "raft", err)
	}
	w.node = node
	if *writeRate > 0 {
		go w.run(time.Duration(float64(time.Second) / *writeRate))
	}
	fatal(log, "serve", raft.Serve(node, acceptLogger{layer, log}))
}

// acceptLogger logs each inbound connection and whether it uses MPTCP.
type acceptLogger struct {
	*transport.Layer
	log *slog.Logger
}

func (a acceptLogger) Accept() (c net.Conn, err error) {
	c, err = a.Layer.Accept()
	if err == nil {
		a.log.Info("accepted", "remote", c.RemoteAddr().String(), "mptcp", transport.IsMPTCP(c))
	}
	return c, err
}

type pendingWrite struct {
	term uint64
	at   time.Time // for latency (Go monotonic reading)
	mono float64   // CLOCK_MONOTONIC at submission, for the analysis
}

// writer submits writes while its node leads and reports their fate.
type writer struct {
	node *raft.Node
	log  *slog.Logger

	mu      sync.Mutex
	seq     uint64
	pending map[uint64]pendingWrite // log index -> submission
}

func (w *writer) run(every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for range t.C {
		w.mu.Lock()
		w.seq++
		seq := w.seq
		w.mu.Unlock()
		cmd := kv.Command{Key: fmt.Sprintf("k%d", seq%1000), Value: fmt.Sprint(seq)}
		now, mono := time.Now(), monoclock.Now()
		idx, term, ok := w.node.Submit(cmd.Encode())
		if !ok {
			continue
		}
		w.mu.Lock()
		w.pending[idx] = pendingWrite{term: term, at: now, mono: mono}
		w.mu.Unlock()
	}
}

func (w *writer) onApply(e raft.Entry) {
	w.mu.Lock()
	p, ok := w.pending[e.Index]
	delete(w.pending, e.Index)
	w.mu.Unlock()
	if !ok {
		return
	}
	if e.Term == p.term && e.Type == raft.EntryCommand {
		w.log.Info("commit", "index", e.Index, "term", e.Term,
			"submitted", p.at.Format(time.RFC3339Nano), "submitted_mono", p.mono,
			"latency_ms", ms(time.Since(p.at)))
	} else {
		// Another leader's entry took this index: the write was lost.
		w.log.Info("write_failed", "index", e.Index, "term", p.term,
			"submitted", p.at.Format(time.RFC3339Nano), "submitted_mono", p.mono)
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func fatal(log *slog.Logger, what string, err error) {
	log.Error(what+" failed", "err", err)
	os.Exit(1)
}
