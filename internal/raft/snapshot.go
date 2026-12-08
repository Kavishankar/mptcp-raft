package raft

// maybeSnapshot compacts the log once SnapshotEvery entries have been
// applied since the last snapshot. It runs on the apply goroutine with mu
// held, and releases mu while the FSM serializes itself.
func (n *Node) maybeSnapshot() {
	if n.opt.SnapshotEvery == 0 || n.lastApplied-n.baseIndex() < n.opt.SnapshotEvery {
		return
	}
	idx := n.lastApplied
	term := n.termAt(idx)
	cfg, _ := n.configAt(idx)

	n.mu.Unlock()
	data, err := n.opt.FSM.Snapshot() // FSM is at exactly idx: only this goroutine applies
	n.mu.Lock()
	if err != nil {
		n.log.Error("snapshot failed", "err", err)
		return
	}
	base := n.baseIndex()
	if n.stopped || idx <= base {
		return // a newer snapshot was installed meanwhile
	}
	snap := Snapshot{Index: idx, Term: term, Config: cfg.clone(), Data: data}
	rest := append([]Entry{{Index: idx, Term: term}}, n.entries[idx-base+1:]...)
	n.entries = rest
	n.snapshot = &snap
	n.mustPersist(n.opt.Storage.SaveSnapshot(snap, n.entries[1:]))
	n.log.Info("snapshot", "term", n.term, "index", idx, "bytes", len(data))
}

func (n *Node) installSnapshot(peer, addr string, args InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	if err := n.opt.Transport.Call(peer, addr, MethodInstallSnapshot, &args, &reply); err != nil {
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
	idx := args.Snapshot.Index
	if idx > n.matchIndex[peer] {
		n.matchIndex[peer] = idx
	}
	if n.nextIndex[peer] < idx+1 {
		n.nextIndex[peer] = idx + 1
	}
	n.advanceCommit()
}

// HandleInstallSnapshot implements the InstallSnapshot receiver rules
// (paper Figure 13, single chunk).
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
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
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	s := args.Snapshot
	base := n.baseIndex()
	if s.Index <= base || s.Index <= n.commitIndex {
		return nil // we already have everything it covers
	}
	sentinel := Entry{Index: s.Index, Term: s.Term}
	if s.Index <= n.lastIndex() && n.termAt(s.Index) == s.Term {
		// Keep the entries that follow the snapshot (paper Figure 13, step 6).
		n.entries = append([]Entry{sentinel}, n.entries[s.Index-base+1:]...)
	} else {
		n.entries = []Entry{sentinel}
	}
	n.snapshot = &s
	n.mustPersist(n.opt.Storage.SaveSnapshot(s, n.entries[1:]))
	n.recomputeConfig()
	n.commitIndex = s.Index
	if n.lastApplied < s.Index {
		n.pendingSnap = &s
		n.applyCond.Broadcast()
	}
	n.log.Info("snapshot_installed", "term", n.term, "index", s.Index, "leader", args.LeaderID)
	return nil
}
