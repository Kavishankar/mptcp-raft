package raft

import (
	"errors"
	"log/slog"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// ErrTimeout is returned when an RPC gets no reply within the timeout.
var ErrTimeout = errors.New("raft: rpc timeout")

// Service exposes a Node's handlers to net/rpc under the name "Raft".
type Service struct{ n *Node }

func (s *Service) RequestVote(a *RequestVoteArgs, r *RequestVoteReply) error {
	return s.n.HandleRequestVote(a, r)
}

func (s *Service) AppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply) error {
	return s.n.HandleAppendEntries(a, r)
}

func (s *Service) InstallSnapshot(a *InstallSnapshotArgs, r *InstallSnapshotReply) error {
	return s.n.HandleInstallSnapshot(a, r)
}

// Serve answers RPCs for n on every connection accepted from ln. It returns
// when ln fails.
func Serve(n *Node, ln net.Listener) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &Service{n}); err != nil {
		return err
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go srv.ServeConn(conn)
	}
}

// RPCTransport is a Transport over net/rpc (gob encoding). It keeps one
// long-lived connection per peer; several calls may be in flight on it at
// once. A call that gets no reply within Timeout fails with ErrTimeout. After
// RedialAfter consecutive timeout periods with no successful reply, or on any
// connection error, the connection is closed and the next call dials a new
// one. Calls are pipelined, so many can time out together in one stall; a
// timeout only counts toward RedialAfter if its call was sent after the
// previous counted timeout fired. RedialAfter=3 with a 500 ms timeout thus
// means roughly 1.5 s without any reply, not three calls lost in one stall.
type RPCTransport struct {
	Dial        func(addr string, timeout time.Duration) (net.Conn, error)
	IsMPTCP     func(net.Conn) bool
	Timeout     time.Duration
	RedialAfter int
	Log         *slog.Logger

	mu    sync.Mutex
	peers map[string]*peerConn
}

type peerConn struct {
	mu          sync.Mutex
	client      *rpc.Client
	dialing     bool
	timeouts    int
	lastTimeout time.Time // when the last counted timeout fired
	dials       int
}

func (t *RPCTransport) peer(id string) *peerConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.peers == nil {
		t.peers = map[string]*peerConn{}
	}
	p := t.peers[id]
	if p == nil {
		p = &peerConn{}
		t.peers[id] = p
	}
	return p
}

var errDialing = errors.New("raft: dial in progress")

// client returns the peer's connection, dialing if there is none. Only one
// dial runs at a time per peer; concurrent callers fail fast meanwhile.
func (t *RPCTransport) client(id, addr string, p *peerConn) (*rpc.Client, error) {
	p.mu.Lock()
	if p.client != nil {
		c := p.client
		p.mu.Unlock()
		return c, nil
	}
	if p.dialing {
		p.mu.Unlock()
		return nil, errDialing
	}
	p.dialing = true
	p.mu.Unlock()

	conn, err := t.Dial(addr, t.Timeout)

	p.mu.Lock()
	defer p.mu.Unlock()
	p.dialing = false
	if err != nil {
		t.Log.Debug("dial failed", "peer", id, "err", err)
		return nil, err
	}
	p.dials++
	p.timeouts = 0
	p.client = rpc.NewClient(conn)
	t.Log.Info("connected", "peer", id, "addr", addr, "local", conn.LocalAddr().String(),
		"mptcp", t.IsMPTCP != nil && t.IsMPTCP(conn), "dials", p.dials)
	return p.client, nil
}

// drop closes c if it is still the peer's current connection.
func (t *RPCTransport) drop(id string, p *peerConn, c *rpc.Client, reason string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != c {
		return
	}
	p.client = nil
	p.timeouts = 0
	c.Close()
	t.Log.Info("redial", "peer", id, "reason", reason, "err", errString(err))
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (t *RPCTransport) Call(id, addr, method string, args, reply any) error {
	p := t.peer(id)
	c, err := t.client(id, addr, p)
	if err != nil {
		return err
	}
	sent := time.Now()
	call := c.Go(method, args, reply, make(chan *rpc.Call, 1))
	timer := time.NewTimer(t.Timeout)
	defer timer.Stop()
	select {
	case <-call.Done:
		if call.Error != nil {
			var se rpc.ServerError
			if !errors.As(call.Error, &se) { // transport failure, not a handler error
				t.drop(id, p, c, "error", call.Error)
			}
			return call.Error
		}
		p.mu.Lock()
		if p.client == c {
			p.timeouts = 0
		}
		p.mu.Unlock()
		return nil
	case <-timer.C:
		p.mu.Lock()
		redial := false
		if p.client == c && sent.After(p.lastTimeout) {
			p.timeouts++
			p.lastTimeout = time.Now()
			redial = t.RedialAfter > 0 && p.timeouts >= t.RedialAfter
		}
		p.mu.Unlock()
		if redial {
			t.drop(id, p, c, "timeouts", ErrTimeout)
		}
		return ErrTimeout
	}
}
