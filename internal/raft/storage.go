package raft

import (
	"bufio"
	"encoding/gob"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState is everything a node reloads after a restart.
type PersistentState struct {
	Term     uint64
	VotedFor string
	Snapshot *Snapshot // nil if none
	Log      []Entry   // entries after the snapshot, in index order
}

// Storage persists Raft state. Every method must be durable when it returns.
type Storage interface {
	Load() (PersistentState, error)
	SaveState(term uint64, votedFor string) error
	// AppendLog appends entries to the end of the persisted log.
	AppendLog(entries []Entry) error
	// RewriteLog replaces the persisted log (used after truncation).
	RewriteLog(entries []Entry) error
	// SaveSnapshot stores snap and replaces the log with entries (those after
	// snap.Index).
	SaveSnapshot(snap Snapshot, entries []Entry) error
}

// FileStorage keeps state in a directory:
//
//	state.json    term and vote (write temp, fsync, rename)
//	log.jsonl     one JSON entry per line, appended and fsynced
//	snapshot.gob  latest snapshot (write temp, fsync, rename)
type FileStorage struct {
	dir string
	mu  sync.Mutex
	log *os.File
}

// NewFileStorage opens (creating if needed) a storage directory.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "log.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &FileStorage{dir: dir, log: f}, nil
}

type fileState struct {
	Term     uint64
	VotedFor string
}

func (s *FileStorage) Load() (PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ps PersistentState

	if b, err := os.ReadFile(filepath.Join(s.dir, "state.json")); err == nil {
		var st fileState
		if err := json.Unmarshal(b, &st); err != nil {
			return ps, err
		}
		ps.Term, ps.VotedFor = st.Term, st.VotedFor
	} else if !errors.Is(err, fs.ErrNotExist) {
		return ps, err
	}

	if f, err := os.Open(filepath.Join(s.dir, "snapshot.gob")); err == nil {
		var snap Snapshot
		err := gob.NewDecoder(f).Decode(&snap)
		f.Close()
		if err != nil {
			return ps, err
		}
		ps.Snapshot = &snap
	} else if !errors.Is(err, fs.ErrNotExist) {
		return ps, err
	}

	f, err := os.Open(filepath.Join(s.dir, "log.jsonl"))
	if err != nil {
		return ps, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	var base uint64
	if ps.Snapshot != nil {
		base = ps.Snapshot.Index
	}
	for sc.Scan() {
		var e Entry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			break // torn final line after a crash
		}
		if e.Index <= base {
			continue // already covered by the snapshot
		}
		if n := len(ps.Log); n > 0 && e.Index != ps.Log[n-1].Index+1 {
			break
		}
		if len(ps.Log) == 0 && e.Index != base+1 {
			break
		}
		ps.Log = append(ps.Log, e)
	}
	return ps, nil
}

func (s *FileStorage) SaveState(term uint64, votedFor string) error {
	b, _ := json.Marshal(fileState{Term: term, VotedFor: votedFor})
	return writeAtomic(s.dir, "state.json", func(f *os.File) error {
		_, err := f.Write(b)
		return err
	})
}

func encodeEntries(entries []Entry) []byte {
	var buf []byte
	for _, e := range entries {
		b, _ := json.Marshal(e)
		buf = append(buf, b...)
		buf = append(buf, '\n')
	}
	return buf
}

func (s *FileStorage) AppendLog(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.log.Write(encodeEntries(entries)); err != nil {
		return err
	}
	return s.log.Sync()
}

func (s *FileStorage) RewriteLog(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rewriteLocked(entries)
}

func (s *FileStorage) rewriteLocked(entries []Entry) error {
	err := writeAtomic(s.dir, "log.jsonl", func(f *os.File) error {
		_, err := f.Write(encodeEntries(entries))
		return err
	})
	if err != nil {
		return err
	}
	s.log.Close()
	s.log, err = os.OpenFile(filepath.Join(s.dir, "log.jsonl"), os.O_WRONLY|os.O_APPEND, 0o644)
	return err
}

func (s *FileStorage) SaveSnapshot(snap Snapshot, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := writeAtomic(s.dir, "snapshot.gob", func(f *os.File) error {
		return gob.NewEncoder(f).Encode(snap)
	})
	if err != nil {
		return err
	}
	return s.rewriteLocked(entries)
}

// writeAtomic writes name in dir via a temp file, fsync and rename, then
// fsyncs the directory so the rename itself is durable.
func writeAtomic(dir, name string, write func(*os.File) error) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// MemStorage is an in-memory Storage for tests. It survives a simulated crash
// as long as the same value is handed to the restarted node.
type MemStorage struct {
	mu sync.Mutex
	ps PersistentState
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (s *MemStorage) Load() (PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ps := s.ps
	ps.Log = append([]Entry(nil), s.ps.Log...)
	if s.ps.Snapshot != nil {
		snap := *s.ps.Snapshot
		ps.Snapshot = &snap
	}
	return ps, nil
}

func (s *MemStorage) SaveState(term uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ps.Term, s.ps.VotedFor = term, votedFor
	return nil
}

func (s *MemStorage) AppendLog(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ps.Log = append(s.ps.Log, entries...)
	return nil
}

func (s *MemStorage) RewriteLog(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ps.Log = append([]Entry(nil), entries...)
	return nil
}

func (s *MemStorage) SaveSnapshot(snap Snapshot, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ps.Snapshot = &snap
	s.ps.Log = append([]Entry(nil), entries...)
	return nil
}
