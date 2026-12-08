package raft

import (
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// A peer that accepts connections but never answers: with pipelined calls
// every 50 ms, a 100 ms timeout and RedialAfter=3, the transport must redial
// after about 3 timeout periods (~300 ms), not after the first stall.
func TestRPCTransportRedialCountsTimeoutPeriods(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var accepted atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go io.Copy(io.Discard, c) // read requests, never reply
		}
	}()

	tr := &RPCTransport{
		Dial: func(addr string, timeout time.Duration) (net.Conn, error) {
			return net.DialTimeout("tcp", addr, timeout)
		},
		Timeout: 100 * time.Millisecond, RedialAfter: 3,
		Log: slog.New(slog.DiscardHandler),
	}
	start := time.Now()
	var redialAt time.Duration
	done := make(chan struct{})
	go func() {
		defer close(done)
		for time.Since(start) < 800*time.Millisecond {
			if accepted.Load() >= 2 && redialAt == 0 {
				redialAt = time.Since(start)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	tick := time.NewTicker(10 * time.Millisecond) // heavy pipelining
	defer tick.Stop()
	for time.Since(start) < 800*time.Millisecond {
		<-tick.C
		go tr.Call("p", ln.Addr().String(), MethodAppendEntries,
			&AppendEntriesArgs{}, &AppendEntriesReply{})
	}
	<-done
	if redialAt == 0 {
		t.Fatal("never redialed")
	}
	// First counted timeout at ~100 ms, then each later counted one needs a
	// call sent after it: ~200 ms, ~300 ms. Allow scheduling slack.
	if redialAt < 250*time.Millisecond || redialAt > 500*time.Millisecond {
		t.Fatalf("redialed after %v, want about 300 ms (3 timeout periods)", redialAt)
	}
}
