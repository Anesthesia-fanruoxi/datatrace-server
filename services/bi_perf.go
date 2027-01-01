package services

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

type biPair struct{ task, target string }

var latencyBounds = []int64{10, 25, 50, 100, 250, 500, 750, 1000, 1500, 2000, 3000, 5000, 10000, 30000, 60000, 300000, 3600000}

type biMeter struct {
	BICount
	Read, CommitUS, LatencyMS, Samples int64
	Histogram                          [18]int64
	MaxMS, AlertMS                     int64
	Last                               time.Time
}

func (b *BI) meter(p biPair) *biMeter {
	if b.meters[p] == nil {
		b.meters[p] = &biMeter{}
	}
	return b.meters[p]
}
func (b *BI) read(task, target string, n int64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.meter(biPair{task, target}).Read += n
	b.mu.Unlock()
}
func (b *BI) commit(task, target string, n BICount, start time.Time, source uint32) {
	if b == nil {
		return
	}
	elapsed := time.Since(start).Microseconds()
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.meter(biPair{task, target})
	m.add(n)
	m.CommitUS += elapsed
	if source > 0 {
		latency := max(int64(0), time.Now().UnixMilli()-int64(source)*1000)
		m.Samples++
		m.LatencyMS += latency
		m.Histogram[sort.Search(len(latencyBounds), func(i int) bool { return latency <= latencyBounds[i] })]++
		if time.Since(m.Last) > 5*time.Second {
			m.MaxMS = 0
		}
		m.MaxMS = max(m.MaxMS, latency)
		m.AlertMS = max(m.AlertMS, latency)
		m.Last = time.Now()
	}
}
func (s *replicaTarget) measure(ops transactionOps, skipped error, start time.Time, source uint32, transactions int64) {
	b := s.run.svc.metrics.analytics()
	if b == nil || len(ops) == 0 {
		return
	}
	n := BICount{Transactions: transactions}
	for _, v := range ops {
		if skipped != nil {
			n.Skipped += v.total()
		} else {
			n.Inserts += v.Insert
			n.Updates += v.Update
			n.Deletes += v.Delete
			n.Payload += v.Bytes
		}
	}
	b.commit(s.task, s.id, n, start, source)
}
func (b *BI) flows() map[biPair]KafkaFlow {
	out := map[biPair]KafkaFlow{}
	k := b.ctl.incrSync.kafka
	if k == nil {
		return out
	}
	k.flowMu.Lock()
	defer k.flowMu.Unlock()
	for _, f := range k.flows {
		c := *f
		calcLag(&c)
		p := biPair{f.TaskID, f.TargetID}
		v := out[p]
		v.Produced += c.Produced
		v.Consumed += c.ConsumedMessages
		v.Lag += c.Lag
		out[p] = v
	}
	return out
}
func (b *BI) Export(w io.Writer) {
	b.ctl.incrSync.ExportPipeline(w)
	flows := b.flows()
	b.mu.Lock()
	snapshot := map[biPair]biMeter{}
	for p, m := range b.meters {
		snapshot[p] = *m
		m.MaxMS = 0
	}
	b.mu.Unlock()
	for p, m := range snapshot {
		f := flows[p]
		labels := fmt.Sprintf("task_id=%q,target_id=%q", p.task, p.target)
		running := 0
		if b.ctl.execMgr.IsRunning(p.task) {
			running = 1
		}
		for k, v := range map[string]int64{"rows_total": m.rows(), "read_total": m.Read, "bytes_total": m.Payload, "transactions_total": m.Transactions, "skipped_rows_total": m.Skipped, "failed_total": m.Failed, "retries_total": m.Retries, "commit_us_total": m.CommitUS, "latency_ms_sum": m.LatencyMS, "latency_ms_count": m.Samples, "latency_ms_max": m.MaxMS, "produced_total": f.Produced, "consumed_total": f.Consumed, "lag": f.Lag, "running": int64(running)} {
			fmt.Fprintf(w, "datatrace_sync_%s{%s} %d\n", k, labels, v)
		}
		for op, v := range map[string]int64{"insert": m.Inserts, "update": m.Updates, "delete": m.Deletes} {
			fmt.Fprintf(w, "datatrace_sync_operations_total{%s,operation=%q} %d\n", labels, op, v)
		}
		var total int64
		for i, v := range m.Histogram {
			total += v
			le := "+Inf"
			if i < len(latencyBounds) {
				le = strconv.FormatInt(latencyBounds[i], 10)
			}
			fmt.Fprintf(w, "datatrace_sync_latency_ms_bucket{%s,le=%q} %d\n", labels, le, total)
		}
	}
}
func (b *BI) evaluate() {
	for p, f := range b.flows() {
		b.alert(p.task, "lag", float64(f.Lag), "Kafka 积压")
	}
	b.mu.Lock()
	l := map[string]int64{}
	for p, m := range b.meters {
		l[p.task] = max(l[p.task], m.AlertMS)
		m.AlertMS = 0
	}
	b.mu.Unlock()
	for task, v := range l {
		b.alert(task, "latency_ms", float64(v), "同步延迟 ms")
	}
}
func (b *BI) Performance(ctx context.Context, from, to int64, task, target string) (any, error) {
	if b.vm == "" {
		return nil, fmt.Errorf("尚未配置内部 VictoriaMetrics")
	}
	step := int64(5)
	for _, s := range []int64{5, 10, 60, 120, 300, 900, 3600, 86400} {
		step = s
		if (to-from)/1000/s <= 720 {
			break
		}
	}
	labels := "job=\"datatrace-server\""
	if task != "" {
		labels += ",task_id=" + strconv.Quote(task)
	}
	if target != "" {
		labels += ",target_id=" + strconv.Quote(target)
	}
	window := fmt.Sprintf("[%ds]", max(step, 20))
	metric := func(k string) string { return "datatrace_sync_" + k + "{" + labels + "}" }
	rate := func(k string) string { return "sum(rate(" + metric(k) + window + "))" }
	hist := "sum(rate(" + metric("latency_ms_bucket") + window + ")) by (le)"
	queries := map[string]string{"read_rps": rate("read_total"), "write_rps": rate("rows_total"), "bytes_per_sec": rate("bytes_total"), "tps": rate("transactions_total"), "avg_ms": rate("latency_ms_sum") + "/" + rate("latency_ms_count"), "p95_ms": "histogram_quantile(0.95," + hist + ")", "p99_ms": "histogram_quantile(0.99," + hist + ")", "max_ms": "max(max_over_time(" + metric("latency_ms_max") + window + "))", "commit_ms": rate("commit_us_total") + "/1000/" + rate("transactions_total"), "produced": rate("produced_total"), "consumed": rate("consumed_total"), "lag": "sum(last_over_time(" + metric("lag") + window + "))", "running": "sum(last_over_time(" + metric("running") + window + "))"}
	for _, k := range []string{"insert", "update", "delete"} {
		queries[k+"_rps"] = strings.Replace(rate("operations_total"), "{", "{operation=\""+k+"\",", 1)
	}
	list, err := b.vmRange(ctx, from, to, step, queries)
	if err != nil {
		return nil, err
	}
	for _, p := range list {
		if _, ok := p["lag"]; !ok {
			continue
		}
		if p["lag"] == 0 {
			p["eta_seconds"] = 0
		} else if net := p["consumed"] - p["produced"]; net > 0 {
			p["eta_seconds"] = p["lag"] / net
		}
	}
	return list, nil
}
func (b *BI) vmRange(ctx context.Context, from, to, step int64, queries map[string]string) ([]map[string]float64, error) {
	var parts []string
	for k, q := range queries {
		parts = append(parts, fmt.Sprintf("label_set((%s),\"field\",%q)", q, k))
	}
	v := url.Values{"nocache": {"1"}, "query": {"(" + strings.Join(parts, ",") + ")"}, "step": {fmt.Sprint(step)}, "start": {fmt.Sprint(to/1000 - ((to-from)/1000/step)*step)}, "end": {fmt.Sprint(to / 1000)}}
	req, err := http.NewRequestWithContext(ctx, "POST", b.vm+"/api/v1/query_range", strings.NewReader(v.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("内部指标服务不可用")
	}
	defer r.Body.Close()
	var res struct {
		Status string
		Data   struct {
			Result []struct {
				Metric map[string]string
				Values [][]any
			}
		}
	}
	if json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&res) != nil || res.Status != "success" {
		return nil, fmt.Errorf("性能查询失败，检查 VM 服务与时间范围")
	}
	points := map[int64]map[string]float64{}
	for _, series := range res.Data.Result {
		for _, row := range series.Values {
			if len(row) != 2 {
				continue
			}
			t, ok := row[0].(float64)
			n, e := strconv.ParseFloat(fmt.Sprint(row[1]), 64)
			if !ok || e != nil || math.IsNaN(n) || math.IsInf(n, 0) {
				continue
			}
			key := int64(t)
			if points[key] == nil {
				points[key] = map[string]float64{"time": t * 1000}
			}
			points[key][series.Metric["field"]] = n
		}
	}
	list := []map[string]float64{}
	for _, p := range points {
		list = append(list, p)
	}
	sort.Slice(list, func(i, j int) bool { return list[i]["time"] < list[j]["time"] })
	return list, nil
}
