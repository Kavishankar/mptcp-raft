package raft

import (
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// Role is a node's current Raft role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// FSM is the replicated state machine. Apply is called for command entries,
// in log order, from a single goroutine; Snapshot and Restore are called from
// that same goroutine, so the FSM needs no locking of its own against them.
type FSM interface {
	Apply(e Entry)
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// Transport sends one RPC to a peer and waits for the reply (or an error,
// including a timeout).
type Transport interface {
	Call(peerID, addr, method string, args, reply any) error
}

// Options configures a Node.
type Options struct {
	ID string
	// Peers is the initial membership (including this node), used when no
	// configuration has been persisted yet.
	Peers Membership

	ElectionMin time.Duration // randomized election timeout range
	ElectionMax time.Duration
	Heartbeat   time.Duration

	// SnapshotEvery takes a snapshot once this many entries have been applied
	// since the last one. 0 disables compaction.
	SnapshotEvery uint64
	// MaxBatch caps entries per AppendEntries (default 256).
	MaxBatch int

	Storage   Storage
	Transport Transport
	FSM       FSM
	// OnApply, if set, is called after every applied entry (any type), from
	// the apply goroutine.
	OnApply func(e Entry)
	Log     *slog.Logger
}

// ErrStopped is returned by RPC handlers of a stopped node.
var ErrStopped = errors.New("raft: node stopped")

// Node is one Raft server.
type Node struct {
	opt Options
	id  string
	log *slog.Logger

	mu       sync.Mutex
	role     Role
	term     uint64
	votedFor string
	leaderID string
	// entries[0] is a sentinel holding the snapshot's index and term; real
	// entries follow, so entries[i].Index == entries[0].Index + i.
	entries     []Entry
	commitIndex uint64
	lastApplied uint64

	config      Membership // latest config in the log (used even if uncommitted)
	configIndex uint64     // index of the entry that set config (0 = initial/snapshot)

	snapshot    *Snapshot // latest snapshot, sent to lagging followers
	pendingSnap *Snapshot // snapshot received from the leader, not yet applied

	nextIndex  map[string]uint64
	matchIndex map[string]uint64
	votes      map[string]bool

	electionDeadline time.Time
	timer            *time.Timer

	applyCond *sync.Cond
	stopped   bool
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// New loads persisted state and starts the node.
func New(opt Options) (*Node, error) {
	if opt.MaxBatch <= 0 {
		opt.MaxBatch = 256
	}
	if opt.Log == nil {
		opt.Log = slog.New(slog.DiscardHandler)
	}
	ps, err := opt.Storage.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{
		opt:      opt,
		id:       opt.ID,
		log:      opt.Log,
		term:     ps.Term,
		votedFor: ps.VotedFor,
		stopCh:   make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.entries = []Entry{{}}
	if ps.Snapshot != nil {
		n.snapshot = ps.Snapshot
		n.entries[0] = Entry{Index: ps.Snapshot.Index, Term: ps.Snapshot.Term}
		if err := opt.FSM.Restore(ps.Snapshot.Data); err != nil {
			return nil, err
		}
		n.commitIndex = ps.Snapshot.Index
		n.lastApplied = ps.Snapshot.Index
	}
	n.entries = append(n.entries, ps.Log...)
	n.recomputeConfig()

	n.log.Info("start", "term", n.term, "voted_for", n.votedFor,
		"last_index", n.lastIndex(), "snapshot_index", n.baseIndex(),
		"members", len(n.config))

	n.mu.Lock()
	n.timer = time.AfterFunc(time.Hour, n.onElectionTimer)
	n.resetElectionTimer()
	n.mu.Unlock()

	n.wg.Add(2)
	go n.applyLoop()
	go n.heartbeatLoop()
	return n, nil
}

// Stop halts the node (a simulated crash: in-memory state is discarded,
// persisted state is kept by Storage).
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.timer.Stop()
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// State reports the node's current term and role.
func (n *Node) State() (term uint64, role Role, leader string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term, n.role, n.leaderID
}

// Submit appends a client command if this node is the leader. It returns the
// entry's index and term; the command is committed once an entry with that
// index and term is applied.
func (n *Node) Submit(cmd []byte) (index, term uint64, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != Leader {
		return 0, 0, false
	}
	e := n.appendLocal(EntryCommand, cmd)
	return e.Index, e.Term, true
}

// ---- log helpers (mu held) ----

func (n *Node) baseIndex() uint64 { return n.entries[0].Index }
func (n *Node) lastIndex() uint64 { return n.entries[len(n.entries)-1].Index }
func (n *Node) lastTerm() uint64  { return n.entries[len(n.entries)-1].Term }

// termAt returns the term of the entry at index i, which must be within
// [baseIndex, lastIndex].
func (n *Node) termAt(i uint64) uint64 { return n.entries[i-n.baseIndex()].Term }

// appendLocal appends a new entry as leader, persists it and starts
// replicating it right away.
func (n *Node) appendLocal(t EntryType, data []byte) Entry {
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Type: t, Data: data}
	n.entries = append(n.entries, e)
	n.mustPersist(n.opt.Storage.AppendLog([]Entry{e}))
	if t == EntryConfig {
		n.applyConfigEntry(e)
	}
	n.advanceCommit()
	n.broadcast()
	return e
}

func (n *Node) mustPersist(err error) {
	if err != nil {
		// A node that cannot persist must not keep acting: its promises
		// (votes, acknowledged entries) would not survive a restart.
		n.log.Error("persist failed", "err", err)
		panic(err)
	}
}

func (n *Node) persistState() {
	n.mustPersist(n.opt.Storage.SaveState(n.term, n.votedFor))
}

// ---- roles and timers (mu held) ----

func (n *Node) randomTimeout() time.Duration {
	lo, hi := n.opt.ElectionMin, n.opt.ElectionMax
	if hi <= lo {
		return lo
	}
	return lo + rand.N(hi-lo)
}

func (n *Node) resetElectionTimer() {
	d := n.randomTimeout()
	n.electionDeadline = time.Now().Add(d)
	n.timer.Reset(d)
}

func (n *Node) setRole(r Role) {
	if n.role != r {
		n.role = r
		n.log.Info("state", "role", r.String(), "term", n.term)
	}
}

// becomeFollower adopts term (if newer) and steps down to follower.
func (n *Node) becomeFollower(term uint64) {
	if term > n.term {
		n.term = term
		n.votedFor = ""
		n.leaderID = ""
		n.persistState()
		n.log.Info("state", "role", Follower.String(), "term", n.term)
		n.role = Follower
		return
	}
	n.setRole(Follower)
}

func (n *Node) onElectionTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if wait := time.Until(n.electionDeadline); wait > 0 {
		n.timer.Reset(wait) // the deadline was pushed back since this fired
		return
	}
	if n.role == Leader {
		n.resetElectionTimer()
		return
	}
	if _, member := n.config[n.id]; !member {
		n.resetElectionTimer() // removed or not yet added: never campaign
		return
	}
	n.startElection()
}

func (n *Node) startElection() {
	n.term++
	n.votedFor = n.id
	n.leaderID = ""
	n.persistState()
	n.log.Info("election_timeout", "term", n.term, "prev_role", n.role.String())
	n.role = Candidate
	n.log.Info("state", "role", Candidate.String(), "term", n.term)
	n.resetElectionTimer()

	n.votes = map[string]bool{n.id: true}
	if n.hasQuorum(n.votes) {
		n.becomeLeader()
		return
	}
	args := RequestVoteArgs{
		Term:         n.term,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.lastTerm(),
	}
	for peer, addr := range n.config {
		if peer == n.id {
			continue
		}
		go n.requestVote(peer, addr, args)
	}
}

func (n *Node) requestVote(peer, addr string, args RequestVoteArgs) {
	var reply RequestVoteReply
	if err := n.opt.Transport.Call(peer, addr, MethodRequestVote, &args, &reply); err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if reply.Term > n.term {
		n.becomeFollower(reply.Term)
		return
	}
	if n.role != Candidate || n.term != args.Term || !reply.VoteGranted {
		return
	}
	n.votes[peer] = true
	if n.hasQuorum(n.votes) {
		n.becomeLeader()
	}
}

// hasQuorum reports whether the set contains a majority of the current
// configuration's members.
func (n *Node) hasQuorum(set map[string]bool) bool {
	count := 0
	for id := range n.config {
		if set[id] {
			count++
		}
	}
	return count > len(n.config)/2
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id
	n.log.Info("state", "role", Leader.String(), "term", n.term)
	n.log.Info("leader", "term", n.term)
	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)
	for peer := range n.config {
		n.nextIndex[peer] = n.lastIndex() + 1
		n.matchIndex[peer] = 0
	}
	// A no-op in the new term lets the leader commit entries from earlier
	// terms (paper §5.4.2), and must commit before any membership change.
	n.appendLocal(EntryNoop, nil)
}

// ---- replication (leader side) ----

func (n *Node) heartbeatLoop() {
	defer n.wg.Done()
	t := time.NewTicker(n.opt.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
			n.mu.Lock()
			if n.role == Leader && !n.stopped {
				n.broadcast()
			}
			n.mu.Unlock()
		}
	}
}

// broadcast sends AppendEntries (or InstallSnapshot) to every follower. It
// does not wait for earlier RPCs to finish, so several may be in flight.
func (n *Node) broadcast() {
	for peer := range n.config {
		if peer != n.id {
			n.sendTo(peer)
		}
	}
}

func (n *Node) sendTo(peer string) {
	addr := n.config[peer]
	next, ok := n.nextIndex[peer]
	if !ok { // peer added by a config change
		next = n.lastIndex() + 1
		n.nextIndex[peer] = next
		n.matchIndex[peer] = 0
	}
	if next <= n.baseIndex() {
		args := InstallSnapshotArgs{Term: n.term, LeaderID: n.id, Snapshot: *n.snapshot}
		go n.installSnapshot(peer, addr, args)
		return
	}
	end := min(n.lastIndex(), next-1+uint64(n.opt.MaxBatch))
	args := AppendEntriesArgs{
		Term:         n.term,
		LeaderID:     n.id,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.termAt(next - 1),
		LeaderCommit: n.commitIndex,
	}
	if end >= next {
		base := n.baseIndex()
		args.Entries = append([]Entry(nil), n.entries[next-base:end-base+1]...)
	}
	go n.appendEntries(peer, addr, args)
}

func (n *Node) appendEntries(peer, addr string, args AppendEntriesArgs) {
	var reply AppendEntriesReply
	if err := n.opt.Transport.Call(peer, addr, MethodAppendEntries, &args, &reply); err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if reply.Term > n.term {
		n.becomeFollower(reply.Term)
		return
	}
	if n.role != Leader || n.term != args.Term {
		return
	}
	if _, member := n.config[peer]; !member {
		return
	}
	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if n.nextIndex[peer] < match+1 {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommit()
		if n.nextIndex[peer] <= n.lastIndex() {
			n.sendTo(peer) // more to send: don't wait for the next heartbeat
		}
		return
	}
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		// If we have entries from ConflictTerm, resume after our last one.
		for i := n.lastIndex(); i > n.baseIndex(); i-- {
			if t := n.termAt(i); t == reply.ConflictTerm {
				next = i + 1
				break
			} else if t < reply.ConflictTerm {
				break
			}
		}
	}
	next = max(next, n.matchIndex[peer]+1, 1)
	if next < n.nextIndex[peer] {
		n.nextIndex[peer] = next
		n.sendTo(peer)
	}
}

// advanceCommit moves commitIndex to the highest current-term index stored
// on a majority (paper §5.3/§5.4.2).
func (n *Node) advanceCommit() {
	if n.role != Leader {
		return
	}
	for i := n.lastIndex(); i > n.commitIndex && i > n.baseIndex(); i-- {
		if n.termAt(i) != n.term {
			break // earlier entries are older terms; never count those directly
		}
		have := map[string]bool{}
		for id := range n.config {
			if id == n.id || n.matchIndex[id] >= i {
				have[id] = true
			}
		}
		if n.hasQuorum(have) {
			n.commitIndex = i
			n.applyCond.Broadcast()
			n.onCommitAdvanced()
			return
		}
	}
}

// ---- RPC handlers (follower side) ----

// HandleRequestVote implements the RequestVote receiver rules.
func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if args.Term > n.term {
		n.becomeFollower(args.Term)
	}
	reply.Term = n.term
	if args.Term < n.term {
		return nil
	}
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		if n.votedFor == "" {
			n.votedFor = args.CandidateID
			n.persistState()
		}
		reply.VoteGranted = true
		n.resetElectionTimer()
		n.log.Info("vote", "term", n.term, "candidate", args.CandidateID)
	}
	return nil
}

// HandleAppendEntries implements the AppendEntries receiver rules.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	reply.Term = n.term
	if args.Term < n.term {
		return nil
	}
	if args.Term > n.term || n.role != Follower {
		n.becomeFollower(args.Term)
		reply.Term = n.term
	}
	if n.leaderID != args.LeaderID {
		n.leaderID = args.LeaderID
		n.log.Info("follow", "term", n.term, "leader", args.LeaderID)
	}
	n.resetElectionTimer()

	prev, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if base := n.baseIndex(); prev < base {
		// The start overlaps our snapshot; those entries are committed and
		// therefore already match. Skip them.
		skip := base - prev
		if skip >= uint64(len(entries)) {
			reply.Success = true
			return nil
		}
		entries = entries[skip:]
		prev, prevTerm = base, n.termAt(base)
	}
	if prev > n.lastIndex() {
		reply.ConflictIndex = n.lastIndex() + 1
		return nil
	}
	if t := n.termAt(prev); t != prevTerm {
		reply.ConflictTerm = t
		first := prev
		for first-1 > n.baseIndex() && n.termAt(first-1) == t {
			first--
		}
		reply.ConflictIndex = first
		return nil
	}

	truncated := false
	var appended []Entry
	for i, e := range entries {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			n.entries = n.entries[:e.Index-n.baseIndex()]
			truncated = true
		}
		appended = entries[i:]
		n.entries = append(n.entries, appended...)
		break
	}
	if truncated {
		n.mustPersist(n.opt.Storage.RewriteLog(n.entries[1:]))
		n.recomputeConfig()
	} else if len(appended) > 0 {
		n.mustPersist(n.opt.Storage.AppendLog(appended))
		for _, e := range appended {
			if e.Type == EntryConfig {
				n.applyConfigEntry(e)
			}
		}
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := prev + uint64(len(entries))
		if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
			n.commitIndex = c
			n.applyCond.Broadcast()
		}
	}
	reply.Success = true
	return nil
}

// ---- applying committed entries ----

func (n *Node) applyLoop() {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.stopped && n.pendingSnap == nil && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			return
		}
		if snap := n.pendingSnap; snap != nil {
			n.pendingSnap = nil
			if snap.Index <= n.lastApplied {
				continue
			}
			n.mu.Unlock()
			err := n.opt.FSM.Restore(snap.Data)
			n.mu.Lock()
			if err != nil {
				n.log.Error("snapshot restore failed", "err", err)
				panic(err)
			}
			n.lastApplied = snap.Index
			continue
		}
		base := n.baseIndex()
		if n.lastApplied < base {
			// Only possible while a pending snapshot is being installed.
			n.lastApplied = base
			continue
		}
		batch := append([]Entry(nil), n.entries[n.lastApplied+1-base:n.commitIndex+1-base]...)
		n.mu.Unlock()
		for _, e := range batch {
			if e.Type == EntryCommand {
				n.opt.FSM.Apply(e)
			}
			if n.opt.OnApply != nil {
				n.opt.OnApply(e)
			}
		}
		n.mu.Lock()
		n.lastApplied = batch[len(batch)-1].Index
		n.maybeSnapshot()
	}
}
