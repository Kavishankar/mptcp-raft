package raft

import "errors"

// Errors returned by membership changes.
var (
	ErrNotLeader        = errors.New("raft: not the leader")
	ErrChangeInProgress = errors.New("raft: a membership change is still uncommitted")
	ErrNotReady         = errors.New("raft: leader has not committed an entry in its term yet")
	ErrNoChange         = errors.New("raft: membership already in that state")
)

// AddServer adds one voting member (Ongaro thesis §4.1, single-server
// change). It returns the index of the config entry; the change is complete
// once that index commits.
func (n *Node) AddServer(id, addr string) (uint64, error) {
	return n.changeMembership(func(m Membership) bool {
		if _, ok := m[id]; ok {
			return false
		}
		m[id] = addr
		return true
	})
}

// RemoveServer removes one member. Removing the leader itself is allowed: it
// keeps leading until the change commits, then steps down.
func (n *Node) RemoveServer(id string) (uint64, error) {
	return n.changeMembership(func(m Membership) bool {
		if _, ok := m[id]; !ok {
			return false
		}
		delete(m, id)
		return true
	})
}

func (n *Node) changeMembership(edit func(Membership) bool) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != Leader {
		return 0, ErrNotLeader
	}
	if n.configIndex > n.commitIndex {
		return 0, ErrChangeInProgress
	}
	// Thesis §4.1 / Ongaro's 2015 raft-dev fix: a new leader must commit an
	// entry of its own term before changing membership.
	if n.commitIndex < n.baseIndex() || n.termAt(n.commitIndex) != n.term {
		return 0, ErrNotReady
	}
	m := n.config.clone()
	if !edit(m) {
		return 0, ErrNoChange
	}
	e := n.appendLocal(EntryConfig, encodeMembership(m))
	return e.Index, nil
}

// Members returns the current (possibly uncommitted) membership.
func (n *Node) Members() Membership {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.config.clone()
}

// applyConfigEntry makes a config entry take effect as soon as it is in the
// log, as the single-server change rules require.
func (n *Node) applyConfigEntry(e Entry) {
	m, err := decodeMembership(e.Data)
	if err != nil {
		n.log.Error("bad config entry", "index", e.Index, "err", err)
		return
	}
	n.config, n.configIndex = m, e.Index
	n.log.Info("config", "term", n.term, "index", e.Index, "members", len(m))
}

// recomputeConfig rebuilds the active config from the log, the snapshot or
// the initial peers (after a restart, truncation or snapshot install).
func (n *Node) recomputeConfig() {
	n.config, n.configIndex = n.configAt(n.lastIndex())
}

// configAt returns the config in effect at log index i, and the index of the
// entry that set it.
func (n *Node) configAt(i uint64) (Membership, uint64) {
	for j := i; j > n.baseIndex(); j-- {
		e := n.entries[j-n.baseIndex()]
		if e.Type != EntryConfig {
			continue
		}
		if m, err := decodeMembership(e.Data); err == nil {
			return m, j
		}
	}
	if n.snapshot != nil && n.snapshot.Config != nil {
		return n.snapshot.Config.clone(), n.snapshot.Index
	}
	return n.opt.Peers.clone(), 0
}

// onCommitAdvanced runs on the leader whenever commitIndex moves.
func (n *Node) onCommitAdvanced() {
	if n.configIndex <= n.commitIndex {
		if _, member := n.config[n.id]; !member && n.role == Leader {
			n.log.Info("removed", "term", n.term)
			n.setRole(Follower)
			n.leaderID = ""
		}
	}
}
