package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// Export only known operational messages. Raw errors can contain row values or connection details.
type SystemLog struct {
	Time    string `json:"_time"`
	Message string `json:"_msg"`
	Service string `json:"service"`
	Task    string `json:"task_id,omitempty"`
	Level   string `json:"level"`
}
type SystemLogs struct {
	endpoint      string
	client        *http.Client
	queue         chan SystemLog
	sent, dropped atomic.Uint64
}

func NewSystemLogs(ctx context.Context, endpoint string) *SystemLogs {
	if endpoint == "" {
		return nil
	}
	s := &SystemLogs{endpoint: strings.TrimRight(endpoint, "/"), client: &http.Client{Timeout: 2 * time.Second}, queue: make(chan SystemLog, 2048)}
	go s.loop(ctx)
	s.Record("", "info", "DataTrace 服务启动")
	return s
}
func (s *SystemLogs) Record(id, level, msg string) {
	if s == nil {
		return
	}
	select {
	case s.queue <- SystemLog{time.Now().UTC().Format(time.RFC3339Nano), msg, "datatrace", id, level}:
	default:
		s.dropped.Add(1)
	}
}
func (s *SystemLogs) TaskEvent(id, category, message string) {
	if s == nil {
		return
	}
	level, msg := "info", "同步步骤更新"
	switch {
	case strings.Contains(message, "跳过整个事务"):
		level, msg = "error", "事务已跳过，请检查目标数据"
	case strings.Contains(message, "从已提交事务重试"):
		level, msg = "warn", "目标写入失败，正在从事务断点重试"
	case strings.Contains(message, "在线调整失败"):
		level, msg = "error", "在线调整失败"
	case category == "error" || strings.Contains(message, "❌"):
		level, msg = "error", "任务执行错误，请查看任务日志"
	case category == "warn" || strings.Contains(message, "⚠"):
		level, msg = "warn", "任务警告，请查看任务日志"
	case strings.Contains(message, "在线配置已生效"):
		msg = "在线配置已生效"
	case strings.Contains(message, "开始在线调整"):
		msg = "开始在线调整"
	case category == "incremental":
		msg = "增量同步状态更新"
	default:
		return
	}
	s.Record(id, level, msg)
}
func (s *SystemLogs) loop(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for len(s.queue) > 0 && ctx.Err() == nil {
			var buf bytes.Buffer
			enc := json.NewEncoder(&buf)
			n := min(len(s.queue), 256)
			for i := 0; i < n; i++ {
				_ = enc.Encode(<-s.queue)
			}
			req, err := http.NewRequestWithContext(ctx, "POST", s.endpoint+"/insert/jsonline?_stream_fields=service", &buf)
			if err == nil {
				req.Header.Set("Content-Type", "application/stream+json")
				var resp *http.Response
				resp, err = s.client.Do(req)
				if err == nil {
					resp.Body.Close()
					if resp.StatusCode/100 != 2 {
						err = fmt.Errorf("HTTP %d", resp.StatusCode)
					}
				}
			}
			if err != nil {
				s.dropped.Add(uint64(n))
				break
			}
			s.sent.Add(uint64(n))
		}
	}
}
func (s *SystemLogs) Stats(ctx context.Context) map[string]any {
	if s == nil {
		return map[string]any{"status": "disabled"}
	}
	status := "unhealthy"
	req, err := http.NewRequestWithContext(ctx, "GET", s.endpoint+"/health", nil)
	if err == nil {
		if r, e := s.client.Do(req); e == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				status = "healthy"
			}
		}
	}
	return map[string]any{"status": status, "sent": s.sent.Load(), "dropped": s.dropped.Load(), "pending": len(s.queue)}
}
func (s *SystemLogs) Recent(ctx context.Context, level string) ([]SystemLog, error) {
	if s == nil {
		return nil, fmt.Errorf("日志收集未启用")
	}
	q := "_time:24h {service=\"datatrace\"}"
	if level == "warn" || level == "error" || level == "info" {
		q += " level:=" + level
	}
	params := url.Values{"query": {q}, "limit": {"100"}}
	req, err := http.NewRequestWithContext(ctx, "GET", s.endpoint+"/select/logsql/query?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("日志服务返回 %d", res.StatusCode)
	}
	out := []SystemLog{}
	dec := json.NewDecoder(io.LimitReader(res.Body, 1<<20))
	for len(out) < 100 {
		var entry SystemLog
		if err := dec.Decode(&entry); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}
