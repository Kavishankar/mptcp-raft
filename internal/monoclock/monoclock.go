// Package monoclock reads the kernel's CLOCK_MONOTONIC and stamps log
// records with it.
//
// The wall clock on this host (WSL2) is stepped back by ~1.8 s about every
// 30 s, so wall-clock timestamps cannot be used to measure intervals across
// events. CLOCK_MONOTONIC is never stepped and, because containers share the
// host kernel, every node and the experiment runner on the host read the same
// clock. Go's time.Now monotonic reading is process-relative, hence the raw
// syscall.
package monoclock

import (
	"context"
	"log/slog"
	"syscall"
	"unsafe"
)

const clockMonotonic = 1 // CLOCK_MONOTONIC

// Now returns CLOCK_MONOTONIC in seconds.
func Now() float64 {
	var ts syscall.Timespec
	syscall.RawSyscall(syscall.SYS_CLOCK_GETTIME, clockMonotonic, uintptr(unsafe.Pointer(&ts)), 0)
	return float64(ts.Sec) + float64(ts.Nsec)/1e9
}

// Handler wraps a slog.Handler and adds a "mono" attribute (CLOCK_MONOTONIC
// seconds) to every record.
type Handler struct{ slog.Handler }

func (h Handler) Handle(ctx context.Context, r slog.Record) error {
	r.AddAttrs(slog.Float64("mono", Now()))
	return h.Handler.Handle(ctx, r)
}

func (h Handler) WithAttrs(as []slog.Attr) slog.Handler { return Handler{h.Handler.WithAttrs(as)} }
func (h Handler) WithGroup(name string) slog.Handler    { return Handler{h.Handler.WithGroup(name)} }
