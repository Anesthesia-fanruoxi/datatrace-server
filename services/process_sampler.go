package services

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Linux /proc/self/stat exposes user and system time in USER_HZ (100 on Linux).
// Missing platform counters are explicitly unavailable, never reported as idle.
type ProcessSampler struct {
	mu    sync.Mutex
	last  time.Time
	ticks int64
	cpu   float64
}

func (p *ProcessSampler) Sample() map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	cpu := float64(-1)
	rss := int64(-1)
	if raw, err := os.ReadFile("/proc/self/stat"); err == nil {
		text := string(raw)
		f := strings.Fields(text[strings.LastIndexByte(text, ')')+1:])
		if len(f) > 21 {
			u, e1 := strconv.ParseInt(f[11], 10, 64)
			s, e2 := strconv.ParseInt(f[12], 10, 64)
			pages, e3 := strconv.ParseInt(f[21], 10, 64)
			if e3 == nil {
				rss = pages * int64(os.Getpagesize())
			}
			if e1 == nil && e2 == nil {
				if p.last.IsZero() {
					p.cpu = -1
					p.last = now
					p.ticks = u + s
				} else if delta := now.Sub(p.last); delta >= 500*time.Millisecond {
					p.cpu = float64(u+s-p.ticks) / delta.Seconds()
					p.last = now
					p.ticks = u + s
				}
				cpu = p.cpu
			}
		}
	}
	return map[string]any{"cpu_percent": cpu, "rss_bytes": rss, "heap_bytes": m.HeapAlloc, "goroutines": runtime.NumGoroutine(), "gc_count": m.NumGC, "gc_pause_ms": float64(m.PauseTotalNs) / 1e6, "cores": runtime.GOMAXPROCS(0)}
}
