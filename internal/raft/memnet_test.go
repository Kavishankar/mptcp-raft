package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// memNet is a simulated network: per-link cuts, random drops and delay.
// RPC arguments and replies are gob round-tripped so nodes share no memory.
type memNet struct {
	mu    sync.Mutex
	nodes map[string]*Node
	cut   map[[2]string]bool
	drop  float64
	delay time.Duration
}

func newMemNet() *memNet {
	return &memNet{nodes: map[string]*Node{}, cut: map[[2]string]bool{}}
}

var errUnreachable = errors.New("memnet: unreachable")

type memTransport struct {
	net  *memNet
	from string
}

func (net *memNet) reachable(a, b string) bool {
	return !net.cut[[2]string{a, b}] && !net.cut[[2]string{b, a}]
}

func (t memTransport) Call(peer, _ string, method string, args, reply any) error {
	n := t.net
	n.mu.Lock()
	dst := n.nodes[peer]
	ok := dst != nil && n.reachable(t.from, peer) && rand.Float64() >= n.drop
	delay := n.delay
	n.mu.Unlock()
	if delay > 0 {
		time.Sleep(time.Duration(rand.Int64N(int64(delay) + 1)))
	}
	if !ok {
		time.Sleep(5 * time.Millisecond)
		return errUnreachable
	}
	a := roundTrip(args)
	var err error
	switch method {
	case MethodRequestVote:
		r := &RequestVoteReply{}
		err = dst.HandleRequestVote(a.(*RequestVoteArgs), r)
		*reply.(*RequestVoteReply) = *r
	case MethodAppendEntries:
		r := &AppendEntriesReply{}
		err = dst.HandleAppendEntries(a.(*AppendEntriesArgs), r)
		*reply.(*AppendEntriesReply) = *r
	case MethodInstallSnapshot:
		r := &InstallSnapshotReply{}
		err = dst.HandleInstallSnapshot(a.(*InstallSnapshotArgs), r)
		*reply.(*InstallSnapshotReply) = *r
	default:
		return fmt.Errorf("unknown method %s", method)
	}
	n.mu.Lock()
	back := n.reachable(t.from, peer) && rand.Float64() >= n.drop
	n.mu.Unlock()
	if !back {
		return errUnreachable // the reply was lost
	}
	return err
}

func roundTrip(v any) any {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		panic(err)
	}
	switch v.(type) {
	case *RequestVoteArgs:
		out := &RequestVoteArgs{}
		gob.NewDecoder(&buf).Decode(out)
		return out
	case *AppendEntriesArgs:
		out := &AppendEntriesArgs{}
		gob.NewDecoder(&buf).Decode(out)
		return out
	case *InstallSnapshotArgs:
		out := &InstallSnapshotArgs{}
		gob.NewDecoder(&buf).Decode(out)
		return out
	}
	panic("roundTrip: unknown type")
}

// testFSM records applied commands; its snapshot is the full list.
type testFSM struct {
	mu      sync.Mutex
	applied []string
}

func (f *testFSM) Apply(e Entry) {
	f.mu.Lock()
	f.applied = append(f.applied, string(e.Data))
	f.mu.Unlock()
}

func (f *testFSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(f.applied)
	return buf.Bytes(), err
}

func (f *testFSM) Restore(b []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = nil
	return gob.NewDecoder(bytes.NewReader(b)).Decode(&f.applied)
}

func (f *testFSM) list() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.applied...)
}

// cluster drives a set of nodes on a memNet and checks safety invariants:
// at most one leader per term, and every node applies the same entry at each
// index (state machine safety, which implies committed entries are never
// lost or changed).
type cluster struct {
	t         *testing.T
	net       *memNet
	ids       []string
	peers     Membership
	nodes     map[string]*Node
	stores    map[string]*MemStorage
	fsms      map[string]*testFSM
	snapEvery uint64

	mu        sync.Mutex
	leaders   map[uint64]string // term -> leader seen
	appliedAt map[uint64]Entry  // index -> first entry applied there
	violation string

	stopCheck chan struct{}
	checkDone chan struct{}
}

func newCluster(t *testing.T, size int, snapEvery uint64) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: newMemNet(), peers: Membership{},
		nodes: map[string]*Node{}, stores: map[string]*MemStorage{}, fsms: map[string]*testFSM{},
		snapEvery: snapEvery, leaders: map[uint64]string{}, appliedAt: map[uint64]Entry{},
		stopCheck: make(chan struct{}), checkDone: make(chan struct{}),
	}
	for i := 1; i <= size; i++ {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.peers[id] = id
		c.stores[id] = NewMemStorage()
	}
	for _, id := range c.ids {
		c.start(id)
	}
	go c.checkLeaders()
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) start(id string) {
	c.startWith(id, c.peers)
}

func (c *cluster) startWith(id string, peers Membership) {
	fsm := &testFSM{}
	n, err := New(Options{
		ID: id, Peers: peers.clone(),
		ElectionMin: 150 * time.Millisecond, ElectionMax: 300 * time.Millisecond,
		Heartbeat:     50 * time.Millisecond,
		SnapshotEvery: c.snapEvery,
		Storage:       c.stores[id],
		Transport:     memTransport{net: c.net, from: id},
		FSM:           fsm,
		OnApply:       func(e Entry) { c.recordApply(id, e) },
	})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	c.mu.Lock()
	c.nodes[id] = n
	c.fsms[id] = fsm
	c.mu.Unlock()
}

func (c *cluster) crash(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	c.net.mu.Lock()
	delete(c.net.nodes, id)
	c.net.mu.Unlock()
	if n != nil {
		n.Stop()
	}
}

func (c *cluster) recordApply(id string, e Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, ok := c.appliedAt[e.Index]
	if !ok {
		c.appliedAt[e.Index] = e
		return
	}
	if prev.Term != e.Term || prev.Type != e.Type || !bytes.Equal(prev.Data, e.Data) {
		c.violation = fmt.Sprintf("%s applied %v at index %d, another node applied %v", id, e, e.Index, prev)
	}
}

func (c *cluster) checkLeaders() {
	defer close(c.checkDone)
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-c.stopCheck:
			return
		case <-tk.C:
		}
		c.mu.Lock()
		nodes := make(map[string]*Node, len(c.nodes))
		for id, n := range c.nodes {
			nodes[id] = n
		}
		c.mu.Unlock()
		for id, n := range nodes {
			term, role, _ := n.State()
			if role != Leader {
				continue
			}
			c.mu.Lock()
			if other, ok := c.leaders[term]; ok && other != id {
				c.violation = fmt.Sprintf("two leaders in term %d: %s and %s", term, other, id)
			}
			c.leaders[term] = id
			c.mu.Unlock()
		}
	}
}

func (c *cluster) shutdown() {
	close(c.stopCheck)
	<-c.checkDone
	c.mu.Lock()
	ids := make([]string, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.crash(id)
	}
	c.assertSafe()
}

func (c *cluster) assertSafe() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.violation != "" {
		c.t.Fatalf("safety violation: %s", c.violation)
	}
}

// partition cuts every link between group a and the rest.
func (c *cluster) isolate(group ...string) {
	in := map[string]bool{}
	for _, g := range group {
		in[g] = true
	}
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	for _, a := range c.ids {
		for _, b := range c.ids {
			if in[a] != in[b] {
				c.net.cut[[2]string{a, b}] = true
			}
		}
	}
}

func (c *cluster) heal() {
	c.net.mu.Lock()
	c.net.cut = map[[2]string]bool{}
	c.net.mu.Unlock()
}

// leader waits for exactly one leader among the given (live, connected)
// nodes and returns it.
func (c *cluster) leader(among ...string) string {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var found []string
		var top uint64
		for _, id := range among {
			c.mu.Lock()
			n := c.nodes[id]
			c.mu.Unlock()
			if n == nil {
				continue
			}
			if term, role, _ := n.State(); role == Leader {
				if term > top {
					top, found = term, []string{id}
				} else if term == top {
					found = append(found, id)
				}
			}
		}
		if len(found) == 1 {
			return found[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no single leader among %v", among)
	return ""
}

// submit retries until some leader accepts cmd and every node in want has
// applied it.
func (c *cluster) commit(cmd string, want ...string) {
	c.t.Helper()
	if len(want) == 0 {
		want = c.ids
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		// Only submit to nodes expected to apply cmd: an isolated stale
		// leader also accepts submissions but can never commit them.
		nodes := make([]*Node, 0, len(want))
		for _, id := range want {
			if n := c.nodes[id]; n != nil {
				nodes = append(nodes, n)
			}
		}
		c.mu.Unlock()
		submitted := false
		for _, n := range nodes {
			if _, _, ok := n.Submit([]byte(cmd)); ok {
				submitted = true
				break
			}
		}
		if !submitted {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		wait := time.Now().Add(2 * time.Second)
		for time.Now().Before(wait) {
			if c.allApplied(cmd, want) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	c.t.Fatalf("command %q not applied on %v", cmd, want)
}

func (c *cluster) allApplied(cmd string, want []string) bool {
	for _, id := range want {
		c.mu.Lock()
		f := c.fsms[id]
		c.mu.Unlock()
		if f == nil {
			return false
		}
		found := false
		for _, s := range f.list() {
			if s == cmd {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
