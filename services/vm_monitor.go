package services

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type VMMonitor struct {
	bi       *BI
	mu       sync.Mutex
	last     time.Time
	snapshot VMStatus
}

func NewVMMonitor(b *BI) *VMMonitor { return &VMMonitor{bi: b} }

type VMStatus struct {
	Status    string             `json:"status"`
	Version   string             `json:"version"`
	Retention string             `json:"retention"`
	Latency   float64            `json:"latency_ms"`
	Stats     map[string]float64 `json:"stats"`
	Targets   []VMTarget         `json:"targets"`
	Warnings  []string           `json:"warnings"`
}
type VMTarget struct {
	Job        string  `json:"job"`
	Instance   string  `json:"instance"`
	Health     string  `json:"health"`
	LastScrape string  `json:"last_scrape"`
	Duration   float64 `json:"duration_ms"`
	Samples    int     `json:"samples"`
}

func (m *VMMonitor) get(ctx context.Context, path string, read func(io.Reader) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.bi.vm+path, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("VM HTTP %d", res.StatusCode)
	}
	return read(io.LimitReader(res.Body, 4<<20))
}
func (m *VMMonitor) Status(ctx context.Context) VMStatus {
	s := VMStatus{Status: "disabled", Stats: map[string]float64{}, Targets: []VMTarget{}, Warnings: []string{}}
	if m.bi == nil || m.bi.vm == "" {
		return s
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if time.Since(m.last) < 8*time.Second {
		return m.snapshot
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := m.get(ctx, "/health", func(r io.Reader) error { _, err := io.Copy(io.Discard, r); return err })
	s.Latency = float64(time.Since(start).Microseconds()) / 1000
	if err != nil {
		s.Status = "unhealthy"
		s.Warnings = append(s.Warnings, "VictoriaMetrics 健康检查失败")
	} else {
		s.Status = "healthy"
		if m.get(ctx, "/metrics", s.readMetrics) != nil {
			s.Warnings = append(s.Warnings, "无法读取服务指标")
		}
		if m.get(ctx, "/api/v1/targets", s.readTargets) != nil {
			s.Warnings = append(s.Warnings, "无法读取采集目标")
		}
		if m.get(ctx, "/api/v1/status/tsdb?topN=20", s.readCardinality) != nil {
			s.Warnings = append(s.Warnings, "无法读取时序基数")
		}
		if len(s.Warnings) > 0 {
			s.Status = "degraded"
		}
	}
	if ctx.Err() != context.Canceled {
		m.last = start
		m.snapshot = s
	}
	return s
}
func (s *VMStatus) readTargets(r io.Reader) error {
	var v struct {
		Status string
		Data   struct {
			ActiveTargets []struct {
				Labels             map[string]string
				Health, LastScrape string
				LastScrapeDuration float64
				LastSamplesScraped int
			}
		}
	}
	if json.NewDecoder(r).Decode(&v) != nil || v.Status != "success" {
		return fmt.Errorf("VM targets unavailable")
	}
	server := false
	bad := 0
	for _, t := range v.Data.ActiveTargets {
		job := t.Labels["job"]
		if job == "datatrace-server" {
			server = true
		}
		if t.Health != "up" {
			bad++
		}
		// Forward only display fields. Scrape URLs, raw errors and other labels can contain secrets.
		s.Targets = append(s.Targets, VMTarget{job, t.Labels["instance"], t.Health, t.LastScrape, t.LastScrapeDuration * 1000, t.LastSamplesScraped})
	}
	if !server {
		s.Warnings = append(s.Warnings, "缺少 datatrace-server 采集任务")
	}
	if bad > 0 {
		s.Warnings = append(s.Warnings, fmt.Sprintf("%d 个采集目标异常", bad))
	}
	return nil
}
func (s *VMStatus) readCardinality(r io.Reader) error {
	var v struct {
		Status string
		Data   struct {
			TotalSeries                int
			LabelValueCountByLabelName []struct {
				Name  string
				Value int
			}
		}
	}
	if json.NewDecoder(r).Decode(&v) != nil || v.Status != "success" {
		return fmt.Errorf("VM cardinality unavailable")
	}
	s.Stats["series"] = float64(v.Data.TotalSeries)
	for _, l := range v.Data.LabelValueCountByLabelName {
		if l.Name == "__name__" {
			s.Stats["names"] = float64(l.Value)
		}
	}
	return nil
}

var vmVersion = regexp.MustCompile(`short_version="([^"]+)"`)
var vmRetention = regexp.MustCompile(`name="retentionPeriod",\s*value="([^"]+)"`)

func (s *VMStatus) readMetrics(r io.Reader) error {
	scanner := bufio.NewScanner(r)
	v := s.Stats
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		value, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			continue
		}
		name, labels, _ := strings.Cut(line[:i], "{")
		switch name {
		case "vm_app_version":
			if x := vmVersion.FindStringSubmatch(labels); len(x) > 1 {
				s.Version = x[1]
			}
		case "flag":
			if x := vmRetention.FindStringSubmatch(labels); len(x) > 1 {
				s.Retention = x[1]
			}
		case "process_start_time_seconds":
			v["uptime"] = max(0, float64(time.Now().Unix())-value)
		case "process_resident_memory_bytes":
			v["memory"] = value
		case "vm_cache_entries":
			if strings.Contains(labels, `type="storage/hour_metric_ids"`) {
				v["active"] = value
			}
		case "vm_rows_added_to_storage_total":
			v["samples"] = value
		case "vm_rows_invalid_total", "vm_rows_ignored_total":
			v["rejected"] += value
		case "vm_http_request_errors_total":
			if strings.HasPrefix(labels, `path="/api/v1/query"`) || strings.HasPrefix(labels, `path="/api/v1/query_range"`) {
				v["query_errors"] += value
			}
			if strings.HasPrefix(labels, `path="/api/v1/write"`) || strings.HasPrefix(labels, `path="/api/v1/import`) {
				v["write_errors"] += value
			}
		case "vm_promscrape_scrapes_failed_total":
			v["scrape_errors"] = value
		case "vm_free_disk_space_bytes":
			v["free"] = value
		case "vm_total_disk_space_bytes":
			v["disk"] = value
		case "vm_free_disk_space_limit_bytes":
			v["limit"] = value
		case "vm_storage_is_read_only":
			if value > 0 {
				s.Warnings = append(s.Warnings, "存储已进入只读状态")
			}
		case "vm_data_size_bytes":
			if !strings.Contains(labels, "inmemory") {
				v["stored"] += value
			}
		case "vm_zstd_block_original_bytes_total":
			v["original"] = value
		case "vm_zstd_block_compressed_bytes_total":
			v["compressed"] = value
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if len(v) == 0 {
		return fmt.Errorf("VM metrics unavailable")
	}
	if v["compressed"] > 0 {
		v["ratio"] = v["original"] / v["compressed"]
	}
	if free, ok := v["free"]; ok && free <= max(v["limit"], v["disk"]*0.1) {
		s.Warnings = append(s.Warnings, "磁盘可用空间不足 10% 或已达到只读阈值")
	}
	return nil
}
func (m *VMMonitor) History(ctx context.Context, period string) ([]map[string]float64, error) {
	if m.bi == nil || m.bi.vm == "" {
		return nil, fmt.Errorf("尚未配置 VictoriaMetrics")
	}
	step, ok := map[string]int64{"15m": 5, "1h": 15, "6h": 90, "24h": 360, "7d": 2520}[period]
	if !ok {
		return nil, fmt.Errorf("时间范围无效")
	}
	duration, _ := time.ParseDuration(period)
	if period == "7d" {
		duration = 7 * 24 * time.Hour
	}
	end := (time.Now().Unix() - 5) / min(step, 10) * min(step, 10)
	rate := func(name string) string {
		filter := `job="datatrace-vm"`
		if strings.HasPrefix(name, "vm_http_") || strings.HasPrefix(name, "vm_request_") {
			filter += `,path=~"/api/v1/query(_range)?"`
		}
		return fmt.Sprintf("sum(rate(%s{%s}[%ds]))", name, filter, max(step, 30))
	}
	queries := map[string]string{"writes": rate("vm_rows_added_to_storage_total"), "qps": rate("vm_http_requests_total"), "query_ms": "1000*" + rate("vm_request_duration_seconds_sum") + "/" + rate("vm_request_duration_seconds_count"), "cpu": "100*" + rate("process_cpu_seconds_total"), "read": rate("process_io_storage_read_bytes_total") + "/1024", "write": rate("process_io_storage_written_bytes_total") + "/1024", "memory": `sum(process_resident_memory_bytes{job="datatrace-vm"})/1048576`}
	return m.bi.vmRange(ctx, (end-int64(duration.Seconds()))*1000, end*1000, step, queries)
}
