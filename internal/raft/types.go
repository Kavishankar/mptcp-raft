// Package raft is a from-scratch implementation of the Raft consensus
// protocol (Ongaro & Ousterhout, USENIX ATC 2014): leader election, log
// replication, persistence, single-server membership changes (Ongaro thesis
// §4.1) and log compaction via snapshots.
package raft

import (
	"encoding/json"
	"fmt"
)

// EntryType distinguishes client commands from internal log entries.
type EntryType uint8

const (
	EntryCommand EntryType = iota // client command, applied to the FSM
	EntryNoop                     // appended by a new leader to commit earlier terms
	EntryConfig                   // cluster membership (Data = JSON of Membership)
)

func (t EntryType) String() string {
	switch t {
	case EntryCommand:
		return "command"
	case EntryNoop:
		return "noop"
	case EntryConfig:
		return "config"
	}
	return fmt.Sprintf("type(%d)", uint8(t))
}

// Entry is one log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// Membership maps server ID to its RPC address. Every member votes.
type Membership map[string]string

func (m Membership) clone() Membership {
	c := make(Membership, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func encodeMembership(m Membership) []byte {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err) // map[string]string always marshals
	}
	return b
}

func decodeMembership(b []byte) (Membership, error) {
	var m Membership
	err := json.Unmarshal(b, &m)
	return m, err
}

// Snapshot is the compacted prefix of the log: the FSM state after applying
// every entry up to and including Index.
type Snapshot struct {
	Index  uint64
	Term   uint64
	Config Membership
	Data   []byte
}

// RequestVoteArgs is the RequestVote RPC request (paper Figure 2).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply is the RequestVote RPC response.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is the AppendEntries RPC request (paper Figure 2).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

// AppendEntriesReply is the AppendEntries RPC response. On failure,
// ConflictTerm/ConflictIndex let the leader skip back a whole term at a time
// (paper §5.3, "fast backup").
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
	ConflictTerm  uint64
}

// InstallSnapshotArgs is the InstallSnapshot RPC request (paper Figure 13),
// sent as a single message rather than in chunks.
type InstallSnapshotArgs struct {
	Term     uint64
	LeaderID string
	Snapshot Snapshot
}

// InstallSnapshotReply is the InstallSnapshot RPC response.
type InstallSnapshotReply struct {
	Term uint64
}

// RPC method names, as registered with net/rpc.
const (
	MethodRequestVote     = "Raft.RequestVote"
	MethodAppendEntries   = "Raft.AppendEntries"
	MethodInstallSnapshot = "Raft.InstallSnapshot"
)
