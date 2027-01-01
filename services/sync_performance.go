package services

import (
	"sync"
	"time"
)

// Durations are summed over workers, not percentages of elapsed time.
type SyncPerformance struct {
	Started    time.Time `json:"started"`
	Readers    int       `json:"readers"`
	ReadRows   int64     `json:"read_rows"`
	Written    int64     `json:"written"`
	Staged     int64     `json:"staged"`
	Committed  int64     `json:"committed"`
	ReadBytes  int64     `json:"read_bytes"`
	WriteBytes int64     `json:"write_bytes"`
	ReadMS     float64   `json:"read_ms"`
	WriteMS    float64   `json:"write_ms"`
	WaitMS     float64   `json:"wait_ms"`
	CountMS    float64   `json:"count_ms"`
	VerifyMS   float64   `json:"verify_ms"`
	CommitMS   float64   `json:"commit_ms"`
	Reads      int64     `json:"reads"`
	Writes     int64     `json:"writes"`
}
type syncPerf struct {
	mu   sync.Mutex
	data SyncPerformance
}

func (m *TaskProgressManager) performance(id string) *syncPerf {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if t := m.tasks[id]; t != nil {
		return t.perf
	}
	return nil
}
func (s *TaskControlService) Performance(id string) *SyncPerformance {
	return s.syncStarter.progressMgr.performance(id).snapshot()
}
func (p *syncPerf) snapshot() *SyncPerformance {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	d := p.data
	if d.Started.IsZero() {
		return nil
	}
	return &d
}
func (p *syncPerf) update(f func(*SyncPerformance)) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	f(&p.data)
}
func ms(t time.Time) float64           { return float64(time.Since(t)) / float64(time.Millisecond) }
func (p *syncPerf) wait(t time.Time)   { p.update(func(d *SyncPerformance) { d.WaitMS += ms(t) }) }
func (p *syncPerf) verify(t time.Time) { p.update(func(d *SyncPerformance) { d.VerifyMS += ms(t) }) }

// Logical payload estimate, excluding MySQL protocol framing.
func payloadSize(rows [][]any) int64 {
	var n int64
	for _, row := range rows {
		for _, v := range row {
			switch x := v.(type) {
			case []byte:
				n += int64(len(x))
			case string:
				n += int64(len(x))
			case nil:
			default:
				n += 8
			}
		}
	}
	return n
}
func (p *syncPerf) batch(rows [][]any, read bool) {
	if p == nil {
		return
	}
	n := payloadSize(rows)
	p.update(func(d *SyncPerformance) {
		if read {
			d.ReadRows += int64(len(rows))
			d.ReadBytes += n
		} else {
			d.Written += int64(len(rows))
			d.WriteBytes += n
		}
	})
}
