package services

import (
	"fmt"
	"io"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type stageID int

const (
	capture stageID = iota
	enqueue
	produce
	checkpoint
	poll
	consume
	apply
	commit
	targetSQL
	targetState
	outbox
	stageCount
)

var stageNames = [stageCount]string{"capture", "enqueue", "produce", "checkpoint", "poll", "consume", "apply", "commit", "sql", "state", "outbox"}

type pipelineMeter struct {
	mode      string
	started   time.Time
	stages    [stageCount]stageMeter
	watermark atomic.Int64
	next      atomic.Int64
}
type stageMeter struct {
	mu                            sync.Mutex
	active                        []time.Time
	rows, messages, calls, errors int64
	total                         time.Duration
	seconds                       [61]stageSecond
}
type stageSecond struct {
	sec, rows, calls, errors int64
	total, peak              time.Duration
	hist                     [28]int64 // microsecond buckets, powers of two
}
type stageView struct {
	Rows         int64   `json:"rows"`
	Messages     int64   `json:"messages"`
	Calls        int64   `json:"calls"`
	Errors       int64   `json:"errors"`
	Total        float64 `json:"total_ms"`
	Rate         float64 `json:"rate"`
	Average      float64 `json:"avg_ms"`
	P95          float64 `json:"p95_ms"`
	Max          float64 `json:"max_ms"`
	Active       float64 `json:"active_ms"`
	Window       int64   `json:"window_calls"`
	RecentErrors int64   `json:"window_errors"`
	Busy         float64 `json:"busy_ms"`
}
type pipelineView struct {
	Task    string               `json:"task"`
	Target  string               `json:"target"`
	Key     string               `json:"key"`
	Mode    string               `json:"mode"`
	Started time.Time            `json:"started"`
	Lag     int64                `json:"lag"`
	Pool    map[string]any       `json:"pool"`
	Stages  map[string]stageView `json:"stages"`
	History []map[string]int64   `json:"history,omitempty"`
	Hint    string               `json:"hint"`
}

// Parallel workers can finish out of order. Track all active starts per stage.
func (p *pipelineMeter) begin(id stageID) time.Time {
	if p == nil {
		return time.Time{}
	}
	s := &p.stages[id]
	now := time.Now()
	s.mu.Lock()
	s.active = append(s.active, now)
	s.mu.Unlock()
	return now
}
func (p *pipelineMeter) end(id stageID, start time.Time, rows, msg int64, err error) {
	if p == nil {
		return
	}
	now := time.Now()
	p.stages[id].record(now, now.Sub(start), rows, msg, err)
}
func (s *stageMeter) record(now time.Time, d time.Duration, rows, msg int64, err error) {
	sec := now.Unix()
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, t := range s.active {
		if t.Equal(now.Add(-d)) {
			s.active = append(s.active[:i], s.active[i+1:]...)
			break
		}
	}
	b := &s.seconds[sec%61]
	if b.sec != sec {
		*b = stageSecond{sec: sec}
	}
	if err != nil {
		s.errors++
		b.errors++
		rows = 0
		msg = 0
	}
	s.rows += rows
	s.messages += msg
	s.total += d
	s.calls++
	b.rows += rows
	b.calls++
	b.total += d
	b.peak = max(b.peak, d)
	b.hist[min(len(b.hist)-1, bits.Len64(uint64(max(0, d.Microseconds()-1))))]++
}
func (s *stageMeter) view(now time.Time, window int64, name string, history []map[string]int64) stageView {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := stageView{Rows: s.rows, Messages: s.messages, Calls: s.calls, Errors: s.errors, Total: float64(s.total) / 1e6}
	for _, start := range s.active {
		v.Active = max(v.Active, float64(now.Sub(start))/1e6)
	}
	var w stageSecond
	for i := range s.seconds {
		b := &s.seconds[i]
		age := now.Unix() - b.sec
		if age < 1 || age > 60 {
			continue
		}
		if len(history) > 0 {
			history[60-age][name] = b.rows
		}
		if age > window {
			continue
		}
		w.rows += b.rows
		w.calls += b.calls
		w.errors += b.errors
		w.total += b.total
		w.peak = max(w.peak, b.peak)
		for j, n := range b.hist {
			w.hist[j] += n
		}
	}
	v.Window = w.calls
	v.RecentErrors = w.errors
	v.Rate = float64(w.rows) / float64(window)
	v.Busy = float64(w.total) / 1e6
	v.Max = float64(w.peak) / 1e6
	if w.calls > 0 {
		v.Average = v.Busy / float64(w.calls)
		var sum int64
		for j, n := range w.hist {
			sum += n
			if sum*100 >= w.calls*95 {
				v.P95 = min(v.Max, float64(int64(1)<<j)/1000)
				break
			}
		}
	}
	return v
}
func (s *IncrementalSync) Pipelines(now time.Time, history bool) []pipelineView {
	out := []pipelineView{}
	s.pipelines.Range(func(k, val any) bool {
		p, t := k.(*pipelineMeter), val.(*replicaTarget)
		stats := t.db.Stats()
		v := pipelineView{Task: t.task, Target: t.id, Key: t.checkpointID, Mode: p.mode, Started: p.started, Stages: map[string]stageView{}, Pool: map[string]any{"busy": stats.InUse, "open": stats.OpenConnections, "limit": stats.MaxOpenConnections, "waits": stats.WaitCount, "wait_ms": float64(stats.WaitDuration) / 1e6}}
		if p.mode == "kafka" {
			ks := s.kafka
			topic := t.kafkaTopic()
			ks.flowMu.Lock()
			if f := ks.flows[topic]; f != nil {
				v.Lag = f.Lag
			}
			ks.flowMu.Unlock()
			v.Lag = max(v.Lag, p.watermark.Load()-p.next.Load())
		}
		if history {
			for i := 60; i > 0; i-- {
				v.History = append(v.History, map[string]int64{"time": now.Unix() - int64(i), "capture": 0, "produce": 0, "consume": 0, "apply": 0})
			}
		}
		window := max(int64(1), min(int64(10), now.Unix()-p.started.Unix()))
		for id, name := range stageNames {
			v.Stages[name] = p.stages[id].view(now, window, name, v.History)
		}
		v.Hint = v.diagnose()
		out = append(out, v)
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Task+out[i].Key < out[j].Task+out[j].Key })
	return out
}
func (v pipelineView) diagnose() string {
	s := v.Stages
	for i, label := range [stageCount]string{"Binlog 解析", "投递队列", "Kafka 写入", "生产位点保存", "Kafka 拉取", "消费解码", "目标库写入", "目标库提交", "业务 SQL", "目标位点保存", "BI 统计写入"} {
		m := s[stageNames[i]]
		if m.RecentErrors > 0 {
			return label + "近期有错误，请检查日志"
		}
		if stageID(i) != poll && m.Active > 1000 {
			return label + "单次操作已超过 1 秒"
		}
	}
	if v.Lag > 0 && s["produce"].Rate > s["apply"].Rate*1.05 && s["produce"].Rate-s["apply"].Rate > 10 {
		// Poll includes unbounded idle time before the first record arrives.
		if s["apply"].Busy > s["consume"].Busy && s["apply"].Busy > 3000 {
			key := "sql"
			for _, k := range []string{"state", "outbox", "commit"} {
				if s[k].Busy > s[key].Busy {
					key = k
				}
			}
			if s[key].Busy == 0 {
				return "生产快于提交，消费端主要耗时在目标库事务"
			}
			return "生产快于提交，目标事务中耗时最多的是" + map[string]string{"sql": "业务 SQL", "state": "位点保存", "outbox": " BI 统计写入", "commit": "提交"}[key]
		}
		return "生产快于提交，请对比拉取、解码和目标事务耗时"
	}
	if s["enqueue"].Busy > 3000 {
		if s["checkpoint"].Busy > s["produce"].Busy {
			return "投递等待较长，优先检查生产位点保存"
		}
		return "投递等待较长，优先检查 Kafka 发送与确认"
	}
	if v.Lag > 0 && s["apply"].Rate == 0 {
		return "存在消息积压，近期没有业务行提交"
	}
	if v.Lag > 0 && s["apply"].Rate > s["produce"].Rate {
		return "正在消化积压，提交速度高于生产速度"
	}
	if s["capture"].Rate == 0 && s["apply"].Rate == 0 {
		return "近期没有行变更，等待新数据"
	}
	return "近期未发现明显阻塞"
}
func (s *IncrementalSync) ExportPipeline(w io.Writer) {
	for _, g := range s.Pipelines(time.Now(), false) {
		labels := fmt.Sprintf("task_id=%q,target_id=%q,group_id=%q,mode=%q", g.Task, g.Target, g.Key, g.Mode)
		fmt.Fprintf(w, "datatrace_pipeline_lag_messages{%s} %d\n", labels, g.Lag)
		for _, name := range stageNames {
			m := g.Stages[name]
			for key, n := range map[string]float64{"rows_total": float64(m.Rows), "messages_total": float64(m.Messages), "calls_total": float64(m.Calls), "errors_total": float64(m.Errors), "duration_seconds_total": m.Total / 1000, "active_seconds": m.Active / 1000, "p95_seconds": m.P95 / 1000} {
				fmt.Fprintf(w, "datatrace_pipeline_%s{%s,stage=%q} %g\n", key, labels, name, n)
			}
		}
	}
}
