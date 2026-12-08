// Package heartbeat measures peer-to-peer liveness and RTT over a stream
// transport. A Pinger sends timestamped pings on its own outbound connection;
// the remote Echo handler returns them unchanged as pongs.
package heartbeat

import (
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"
)

const (
	frameLen  = 17 // type(1) + seq(8) + sendTimeUnixNano(8)
	typePing  = 0
	typePong  = 1
	dialRetry = 500 * time.Millisecond
)

// DialFunc opens a connection to a peer address.
type DialFunc func(addr string, timeout time.Duration) (net.Conn, error)

// Echo answers pings on conn until it fails. Run it for every accepted conn.
func Echo(conn net.Conn) error {
	defer conn.Close()
	buf := make([]byte, frameLen)
	for {
		if _, err := io.ReadFull(conn, buf); err != nil {
			return err
		}
		if buf[0] != typePing {
			continue
		}
		buf[0] = typePong
		if _, err := conn.Write(buf); err != nil {
			return err
		}
	}
}

// Pinger keeps a connection to one peer and reports heartbeat statistics.
type Pinger struct {
	Peer     string
	Addr     string
	Interval time.Duration
	Report   time.Duration
	Dial     DialFunc
	IsMPTCP  func(net.Conn) bool
	Log      *slog.Logger

	mu         sync.Mutex
	connected  bool
	mptcp      bool
	reconnects int
	sent       uint64 // last seq sent
	acked      uint64 // highest seq echoed back
	lastPong   time.Time
	maxGap     time.Duration // longest pong-to-pong gap in the current window
	rtts       []time.Duration
}

// Run blocks forever, reconnecting on failure.
func (p *Pinger) Run() {
	go p.reportLoop()
	for {
		conn, err := p.Dial(p.Addr, 2*time.Second)
		if err != nil {
			p.Log.Debug("dial failed", "peer", p.Peer, "err", err)
			time.Sleep(dialRetry)
			continue
		}
		mptcp := p.IsMPTCP(conn)
		p.mu.Lock()
		if p.sent > 0 {
			p.reconnects++
		}
		p.connected, p.mptcp = true, mptcp
		p.lastPong = time.Now()
		p.mu.Unlock()
		p.Log.Info("connected", "peer", p.Peer, "addr", p.Addr,
			"local", conn.LocalAddr().String(), "mptcp", mptcp)

		err = p.session(conn)

		p.mu.Lock()
		p.connected = false
		p.mu.Unlock()
		p.Log.Warn("disconnected", "peer", p.Peer, "err", err)
		time.Sleep(dialRetry)
	}
}

func (p *Pinger) session(conn net.Conn) error {
	defer conn.Close()
	errc := make(chan error, 2)
	done := make(chan struct{})
	defer close(done)

	go func() {
		t := time.NewTicker(p.Interval)
		defer t.Stop()
		buf := make([]byte, frameLen)
		for {
			select {
			case <-done:
				return
			case now := <-t.C:
				p.mu.Lock()
				p.sent++
				seq := p.sent
				p.mu.Unlock()
				buf[0] = typePing
				binary.BigEndian.PutUint64(buf[1:9], seq)
				binary.BigEndian.PutUint64(buf[9:17], uint64(now.UnixNano()))
				if _, err := conn.Write(buf); err != nil {
					errc <- err
					return
				}
			}
		}
	}()

	go func() {
		buf := make([]byte, frameLen)
		for {
			if _, err := io.ReadFull(conn, buf); err != nil {
				errc <- err
				return
			}
			if buf[0] != typePong {
				continue
			}
			now := time.Now()
			seq := binary.BigEndian.Uint64(buf[1:9])
			rtt := now.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(buf[9:17]))))
			p.mu.Lock()
			if seq > p.acked {
				p.acked = seq
			}
			p.maxGap = max(p.maxGap, now.Sub(p.lastPong))
			p.lastPong = now
			p.rtts = append(p.rtts, rtt)
			p.mu.Unlock()
		}
	}()

	return <-errc
}

func (p *Pinger) reportLoop() {
	t := time.NewTicker(p.Report)
	defer t.Stop()
	for now := range t.C {
		p.mu.Lock()
		rtts := p.rtts
		p.rtts = nil
		gap := p.maxGap
		p.maxGap = 0
		var sincePong time.Duration
		if p.connected {
			sincePong = now.Sub(p.lastPong)
			gap = max(gap, sincePong)
		}
		attrs := []any{
			"peer", p.Peer,
			"connected", p.connected,
			"mptcp", p.mptcp,
			"reconnects", p.reconnects,
			"outstanding", p.sent - p.acked,
			"pongs", len(rtts),
			"since_pong_ms", ms(sincePong),
			"max_gap_ms", ms(gap),
		}
		p.mu.Unlock()

		if len(rtts) > 0 {
			slices.Sort(rtts)
			attrs = append(attrs,
				"rtt_p50_ms", ms(rtts[len(rtts)/2]),
				"rtt_max_ms", ms(rtts[len(rtts)-1]))
		}
		p.Log.Info("stats", attrs...)
	}
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
