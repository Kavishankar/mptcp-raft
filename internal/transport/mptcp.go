// Package transport provides MPTCP-enabled listeners and dialers.
//
// Layer satisfies hashicorp/raft's StreamLayer interface (net.Listener plus
// Dial(address, timeout)), so it can be plugged into raft.NewNetworkTransport.
package transport

import (
	"context"
	"net"
	"time"
)

// Layer is a listener that also dials peers, with MPTCP optionally enabled.
type Layer struct {
	net.Listener
	mptcp bool
}

// Listen opens a TCP listener on addr, requesting MPTCP when mptcp is true.
func Listen(addr string, mptcp bool) (*Layer, error) {
	var lc net.ListenConfig
	lc.SetMultipathTCP(mptcp)
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Layer{Listener: ln, mptcp: mptcp}, nil
}

// Dial connects to addr, requesting MPTCP if the layer was created with it.
// The address is a plain string so the signature matches raft.StreamLayer
// after conversion of raft.ServerAddress.
func (l *Layer) Dial(addr string, timeout time.Duration) (net.Conn, error) {
	return Dial(addr, timeout, l.mptcp)
}

// Dial connects to addr, requesting MPTCP when mptcp is true.
func Dial(addr string, timeout time.Duration, mptcp bool) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout}
	d.SetMultipathTCP(mptcp)
	return d.Dial("tcp", addr)
}

// IsMPTCP reports whether conn actually negotiated MPTCP (false means the
// kernel fell back to plain TCP or MPTCP was never requested).
func IsMPTCP(conn net.Conn) bool {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return false
	}
	used, err := tc.MultipathTCP()
	return err == nil && used
}
