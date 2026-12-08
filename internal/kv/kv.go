// Package kv is a minimal key-value state machine for Raft.
package kv

import (
	"encoding/json"
	"sync"

	"mptcp-dist-sys/internal/raft"
)

// Command sets Key to Value.
type Command struct {
	Key   string `json:"k"`
	Value string `json:"v"`
}

// Encode serializes a command for raft.Node.Submit.
func (c Command) Encode() []byte {
	b, _ := json.Marshal(c)
	return b
}

// Store is a map applied from the Raft log. It implements raft.FSM.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *Store { return &Store{data: map[string]string{}} }

func (s *Store) Apply(e raft.Entry) {
	var c Command
	if err := json.Unmarshal(e.Data, &c); err != nil {
		return // not a KV command; ignore
	}
	s.mu.Lock()
	s.data[c.Key] = c.Value
	s.mu.Unlock()
}

func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

func (s *Store) Restore(b []byte) error {
	m := map[string]string{}
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	s.mu.Lock()
	s.data = m
	s.mu.Unlock()
	return nil
}

// Get returns the value for key.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
