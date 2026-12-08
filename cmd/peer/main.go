// Command peer runs an MPTCP heartbeat node: it echoes pings from other peers
// and continuously pings each configured peer, logging RTT/liveness as JSON.
package main

import (
	"flag"
	"log/slog"
	"os"
	"strings"
	"time"

	"mptcp-dist-sys/internal/heartbeat"
	"mptcp-dist-sys/internal/transport"
)

func main() {
	id := flag.String("id", "", "this node's name")
	listen := flag.String("listen", ":7000", "listen address")
	peers := flag.String("peers", "", "comma-separated name=host:port list")
	mptcp := flag.Bool("mptcp", true, "request MPTCP (false = plain TCP baseline)")
	interval := flag.Duration("interval", 100*time.Millisecond, "ping interval")
	report := flag.Duration("report", time.Second, "stats reporting interval")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("node", *id)

	layer, err := transport.Listen(*listen, *mptcp)
	if err != nil {
		log.Error("listen failed", "err", err)
		os.Exit(1)
	}
	log.Info("listening", "addr", layer.Addr().String(), "mptcp_requested", *mptcp)

	for spec := range strings.SplitSeq(*peers, ",") {
		if spec == "" {
			continue
		}
		name, addr, ok := strings.Cut(spec, "=")
		if !ok {
			log.Error("bad peer spec", "spec", spec)
			os.Exit(1)
		}
		p := &heartbeat.Pinger{
			Peer:     name,
			Addr:     addr,
			Interval: *interval,
			Report:   *report,
			Dial:     layer.Dial,
			IsMPTCP:  transport.IsMPTCP,
			Log:      log,
		}
		go p.Run()
	}

	for {
		conn, err := layer.Accept()
		if err != nil {
			log.Error("accept failed", "err", err)
			os.Exit(1)
		}
		log.Info("accepted", "remote", conn.RemoteAddr().String(),
			"mptcp", transport.IsMPTCP(conn))
		go heartbeat.Echo(conn)
	}
}
