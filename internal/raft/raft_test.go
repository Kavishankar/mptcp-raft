package raft

import (
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	term1, _, _ := c.nodes[l].State()
	time.Sleep(time.Second) // no failures: leadership must be stable
	if l2 := c.leader(); l2 != l {
		t.Fatalf("leader changed without failures: %s -> %s", l, l2)
	}
	if term2, _, _ := c.nodes[l].State(); term2 != term1 {
		t.Fatalf("term changed without failures: %d -> %d", term1, term2)
	}
}

func TestReelectionAfterLeaderIsolated(t *testing.T) {
	c := newCluster(t, 3, 0)
	old := c.leader()
	c.isolate(old)
	var rest []string
	for _, id := range c.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	nl := c.leader(rest...)
	if nl == old {
		t.Fatal("isolated node is still the leader")
	}
	c.commit("during-partition", rest...)
	c.heal()
	c.commit("after-heal")
}

func TestNoQuorumNoCommit(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.commit("a")
	l := c.leader()
	c.isolate(l) // the leader alone can't reach a majority
	n := c.nodes[l]
	idx, _, ok := n.Submit([]byte("lost"))
	if !ok {
		t.Skip("leader already stepped down")
	}
	time.Sleep(500 * time.Millisecond)
	n.mu.Lock()
	committed := n.commitIndex >= idx
	n.mu.Unlock()
	if committed {
		t.Fatal("minority leader committed an entry")
	}
	c.heal()
	c.commit("b")
	for _, id := range c.ids {
		if slices.Contains(c.fsms[id].list(), "lost") {
			t.Fatalf("%s applied an entry that was never committed", id)
		}
	}
}

func TestReplicationManyEntries(t *testing.T) {
	c := newCluster(t, 3, 0)
	for i := range 50 {
		c.commit(fmt.Sprintf("cmd-%d", i))
	}
	want := c.fsms[c.ids[0]].list()
	for _, id := range c.ids[1:] {
		if got := c.fsms[id].list(); !slices.Equal(got, want) {
			t.Fatalf("%s applied %v, %s applied %v", id, got, c.ids[0], want)
		}
	}
}

func TestFollowerCatchUpAfterPartition(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.commit("x")
	l := c.leader()
	var f string
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	c.isolate(f)
	var rest []string
	for _, id := range c.ids {
		if id != f {
			rest = append(rest, id)
		}
	}
	for i := range 20 {
		c.commit(fmt.Sprintf("y%d", i), rest...)
	}
	c.heal()
	c.commit("z") // f must catch up (its higher term may force a new election)
}

func TestCrashRestartPersistence(t *testing.T) {
	c := newCluster(t, 3, 0)
	for i := range 10 {
		c.commit(fmt.Sprintf("p%d", i))
	}
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.commit("after-restart")
	for _, id := range c.ids {
		got := c.fsms[id].list()
		if len(got) != 11 || got[0] != "p0" || got[10] != "after-restart" {
			t.Fatalf("%s after restart applied %v", id, got)
		}
	}
}

func TestLeaderCrashRepeated(t *testing.T) {
	c := newCluster(t, 3, 0)
	for round := range 5 {
		c.commit(fmt.Sprintf("r%d-a", round))
		l := c.leader()
		c.crash(l)
		var rest []string
		for _, id := range c.ids {
			if id != l {
				rest = append(rest, id)
			}
		}
		c.commit(fmt.Sprintf("r%d-b", round), rest...)
		c.start(l)
	}
	c.commit("final")
}

func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.net.mu.Lock()
	c.net.drop = 0.1
	c.net.delay = 20 * time.Millisecond
	c.net.mu.Unlock()
	for i := range 30 {
		c.commit(fmt.Sprintf("u%d", i))
		if i%10 == 9 {
			l := c.leader()
			c.isolate(l)
			time.Sleep(400 * time.Millisecond)
			c.heal()
		}
	}
}

func TestSnapshotCompactionAndInstall(t *testing.T) {
	c := newCluster(t, 3, 10)
	l := c.leader()
	var f string
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	c.crash(f)
	var rest []string
	for _, id := range c.ids {
		if id != f {
			rest = append(rest, id)
		}
	}
	for i := range 40 {
		c.commit(fmt.Sprintf("s%d", i), rest...)
	}
	ln := c.nodes[c.leader(rest...)]
	ln.mu.Lock()
	base := ln.baseIndex()
	ln.mu.Unlock()
	if base == 0 {
		t.Fatal("leader never took a snapshot")
	}
	c.start(f) // f is far behind the snapshot: needs InstallSnapshot
	c.commit("after-install")
	want := c.fsms[rest[0]].list()
	if got := c.fsms[f].list(); !slices.Equal(got, want) {
		t.Fatalf("restored follower state differs:\n got %v\nwant %v", got, want)
	}
	// Restart everything: state must come back from snapshot + log.
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.commit("after-full-restart")
	for _, id := range c.ids {
		got := c.fsms[id].list()
		if len(got) != 42 || got[41] != "after-full-restart" {
			t.Fatalf("%s after restart has %d entries", id, len(got))
		}
	}
}

func TestMembershipAddRemove(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.commit("m0")

	// Add n4: it starts knowing only the old members and learns the rest
	// from the log.
	c.ids = append(c.ids, "n4")
	c.stores["n4"] = NewMemStorage()
	c.startWith("n4", Membership{}) // not a member until the leader adds it
	changeOK(t, c, func(n *Node) (uint64, error) { return n.AddServer("n4", "n4") })
	c.commit("m1") // must reach n4 too
	for _, id := range c.ids {
		if got := len(c.nodes[id].Members()); got != 4 {
			t.Fatalf("%s sees %d members, want 4", id, got)
		}
	}

	// Remove the current leader; the rest must elect a new one.
	old := c.leader()
	changeOK(t, c, func(n *Node) (uint64, error) { return n.RemoveServer(old) })
	var rest []string
	for _, id := range c.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	nl := c.leader(rest...)
	if nl == old {
		t.Fatal("removed leader still leads")
	}
	c.crash(old)
	c.commit("m2", rest...)
	if got := len(c.nodes[nl].Members()); got != 3 {
		t.Fatalf("new leader sees %d members, want 3", got)
	}
}

// changeOK retries a membership change on the leader until it is accepted
// and committed.
func changeOK(t *testing.T, c *cluster, change func(*Node) (uint64, error)) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n := c.nodes[c.leader()]
		idx, err := change(n)
		if err == nil {
			for time.Now().Before(deadline) {
				n.mu.Lock()
				done := n.commitIndex >= idx
				n.mu.Unlock()
				if done {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("membership change did not commit")
}

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.SaveState(3, "n2"))
	must(s.AppendLog([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2, Data: []byte("x")}}))
	must(s.AppendLog([]Entry{{Index: 3, Term: 3, Type: EntryNoop}}))
	must(s.RewriteLog([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 3}}))
	must(s.AppendLog([]Entry{{Index: 3, Term: 3, Data: []byte("y")}}))

	// Simulate a torn final write.
	f, _ := os.OpenFile(dir+"/log.jsonl", os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString(`{"Index":4,"Te`)
	f.Close()

	s2, _ := NewFileStorage(dir)
	ps, err := s2.Load()
	must(err)
	if ps.Term != 3 || ps.VotedFor != "n2" || len(ps.Log) != 3 || string(ps.Log[2].Data) != "y" {
		t.Fatalf("loaded %+v", ps)
	}
	must(s2.SaveSnapshot(Snapshot{Index: 2, Term: 3, Data: []byte("snap")}, ps.Log[2:]))
	ps, err = s2.Load()
	must(err)
	if ps.Snapshot == nil || ps.Snapshot.Index != 2 || len(ps.Log) != 1 || ps.Log[0].Index != 3 {
		t.Fatalf("after snapshot loaded %+v", ps)
	}
}
