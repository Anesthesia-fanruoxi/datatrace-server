package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type SystemLog struct {
	Kind     string `json:"kind,omitempty"`
	Category string `json:"category,omitempty"`
	Source   string `json:"source_id,omitempty"`
	Target   string `json:"target_id,omitempty"`
	Database string `json:"database,omitempty"`
	Table    string `json:"table_name,omitempty"`
	Stack    string `json:"stack,omitempty"`
	Time     string `json:"_time"`
	Message  string `json:"_msg"`
	Service  string `json:"service"`
	Task     string `json:"task_id,omitempty"`
	Level    string `json:"level"`
}
type SystemLogs struct {
	sources                     sync.Map
	done                        chan struct{}
	retries, failures, inflight atomic.Uint64
	endpoint                    string
	client                      *http.Client
	queue                       chan SystemLog
	sent, dropped               atomic.Uint64
}

func NewSystemLogs(ctx context.Context, endpoint string, capacity ...int) *SystemLogs {
	if endpoint == "" {
		return nil
	}
	size := 2048
	if len(capacity) > 0 && capacity[0] > 0 {
		size = min(capacity[0], 65536)
	}
	s := &SystemLogs{endpoint: strings.TrimRight(endpoint, "/"), client: &http.Client{Timeout: 3 * time.Second}, queue: make(chan SystemLog, size), done: make(chan struct{})}
	go s.loop(ctx)
	s.Record("", "info", "DataTrace 服务启动")
	return s
}

func (s *SystemLogs) Record(id, level, msg string) {
	s.Emit(SystemLog{Task: id, Kind: "system", Level: level, Message: msg})
}
func (s *SystemLogs) Emit(row SystemLog) SystemLog {
	row.Service = "datatrace"
	row.Time = time.Now().UTC().Format(time.RFC3339Nano)
	if s == nil {
		return row
	}
	if row.Task != "" {
		if source, ok := s.sources.Load(row.Task); ok {
			row.Source = source.(string)
		}
	}
	select {
	case s.queue <- row:
	default:
		s.dropped.Add(1)
	}
	return row
}

func (s *SystemLogs) Bind(id, source string) {
	if s != nil {
		s.sources.Store(id, source)
	}
}
func (s *SystemLogs) Unbind(id string) {
	if s != nil {
		s.sources.Delete(id)
	}
}

var unsafeText = regexp.MustCompile(`(?i)password|passwd|pwd[=:]|authorization|bearer |token[=:]|secret|@tcp|://|encryption_key|private.key|\b(select|insert|update|delete|alter|create|drop|truncate|replace)\s|[\r\n]`)
var mysqlCode = regexp.MustCompile(`Error [0-9]{3,5} (?:\([0-9A-Z]+\))?`)

func safeMessage(msg string) string {
	if code := mysqlCode.FindString(msg); code != "" {
		return "MySQL " + code + "（已隐藏数据库原始错误）"
	}
	if unsafeText.MatchString(msg) || strings.Contains(msg, "panic ") {
		return "已隐藏可能包含敏感信息的日志内容"
	}
	for _, sep := range []string{"失败:", "失败：", "panic:", "err=", "error=", " row=", "args=", "values="} {
		if prefix, _, ok := strings.Cut(msg, sep); ok {
			return prefix + " · 已隐藏错误参数"
		}
	}
	r := []rune(msg)
	return string(r[:min(1024, len(r))])
}
func levelOf(msg string) string {
	switch {
	case strings.Contains(msg, "❌"), strings.Contains(msg, "失败:"), strings.Contains(msg, "失败："), strings.HasSuffix(msg, "失败"), strings.Contains(msg, "[ERROR]"), strings.Contains(msg, "panic"), strings.Contains(msg, "异常"), strings.Contains(msg, "ERROR "):
		return "error"
	case strings.Contains(msg, "⚠"), strings.Contains(msg, "[WARN]"), strings.Contains(msg, "重试"), strings.Contains(msg, "WARN "):
		return "warn"
	case strings.Contains(msg, "[DEBUG]"):
		return "debug"
	}
	return "info"
}
func (s *SystemLogs) TaskEvent(id, category, message string) SystemLog {
	level := levelOf(message)
	if category == "warn" || category == "error" {
		level = category
	}
	msg := safeMessage(message)
	if category == "error" || category == "warn" {
		msg = "任务告警（已隐藏原始参数）"
		if category == "error" {
			msg = "任务执行失败"
		}
		for _, reason := range []string{"跳过整个事务", "从已提交事务重试", "在线调整失败", "无有效断点", "无法续传", "增量断点元数据不完整", "目标表", "旧断点不适用", "全量快照已中断", "跳过策略已开启", "context deadline exceeded", "connection refused", "Access denied", "binlog_format", "配置解析失败", "未配置目标数据源", "追加模式中断"} {
			if strings.Contains(message, reason) {
				msg += " · " + reason
				break
			}
		}
		if code := mysqlCode.FindString(message); code != "" {
			msg += " · " + code
		}
	}
	target := ""
	if parts := strings.Fields(message); len(parts) > 2 && parts[0] == "目标" && len(parts[1]) == 36 {
		target = parts[1]
	}
	return s.Emit(SystemLog{Task: id, Target: target, Kind: "task", Category: category, Level: level, Message: msg})
}

func (s *SystemLogs) TableEvent(id, key, status string) {
	target, table, ok := strings.Cut(key, "/")
	if !ok {
		return
	}
	db, name, ok := strings.Cut(table, ".")
	if !ok {
		return
	}
	level := "info"
	if status == "failed" {
		level = "error"
	}
	s.Emit(SystemLog{Task: id, Kind: "task", Category: "table", Level: level, Target: target, Database: db, Table: name, Message: db + "." + name + " · " + status})
}

// Store function names and line numbers only, without panic values, arguments or host paths.
func Stack() string {
	pcs := make([]uintptr, 24)
	n := runtime.Callers(3, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	var lines []string
	for {
		f, more := frames.Next()
		lines = append(lines, f.Function+":"+strconv.Itoa(f.Line))
		if !more {
			break
		}
	}
	return strings.Join(lines, "\n")
}

type systemWriter struct {
	s              *SystemLogs
	console, debug bool
}

func (s *SystemLogs) Capture(console, debug bool) {
	log.SetFlags(0)
	log.SetOutput(systemWriter{s, console, debug})
}
func (w systemWriter) Write(p []byte) (int, error) {
	msg := strings.TrimSpace(string(p))
	level := levelOf(msg)
	if level == "debug" && !w.debug {
		return len(p), nil
	}

	msg = safeMessage(msg)
	if w.console {
		fmt.Fprintln(os.Stderr, time.Now().Format(time.DateTime), level, msg)
	}
	w.s.Record("", level, msg)
	return len(p), nil
}

func (s *SystemLogs) loop(ctx context.Context) {
	defer close(s.done)
	// Let in-flight HTTP requests finish within the shutdown grace period.
	work, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(4*time.Second, cancel) })
	defer stop()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			drain := work
			for len(s.queue) > 0 && drain.Err() == nil {
				s.batch(drain)
			}
			s.dropped.Add(uint64(len(s.queue)))
			return
		case <-tick.C:
			for len(s.queue) > 0 && ctx.Err() == nil {
				if !s.batch(work) {
					break
				}
			}
		}
	}
}
func (s *SystemLogs) Wait() {
	if s != nil {
		<-s.done
	}
}
func (s *SystemLogs) batch(ctx context.Context) bool {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	n := min(len(s.queue), 256)
	s.inflight.Store(uint64(n))
	defer s.inflight.Store(0)
	for i := 0; i < n; i++ {
		_ = enc.Encode(<-s.queue)
	}
	for i := 0; i < 4; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				s.dropped.Add(uint64(n))
				return false
			case <-time.After(200 * time.Millisecond << (i - 1)):
			}
			s.retries.Add(1)
		}
		req, err := http.NewRequestWithContext(ctx, "POST", s.endpoint+"/insert/jsonline?_stream_fields=service", bytes.NewReader(buf.Bytes()))
		if err != nil {
			break
		}
		req.Header.Set("Content-Type", "application/stream+json")
		resp, err := s.client.Do(req)
		if err == nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				s.sent.Add(uint64(n))
				return true
			}
			if resp.StatusCode < 500 && resp.StatusCode != 429 && resp.StatusCode != 408 {
				s.failures.Add(1)
				break
			}
		}
		s.failures.Add(1)
	}
	s.dropped.Add(uint64(n))
	return false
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
	return map[string]any{"status": status, "sent": s.sent.Load(), "dropped": s.dropped.Load(), "pending": uint64(len(s.queue)) + s.inflight.Load(), "capacity": cap(s.queue), "retries": s.retries.Load(), "failures": s.failures.Load()}
}
