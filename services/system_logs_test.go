package services

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestVictoriaLogsIntegration(t *testing.T) {
	endpoint := os.Getenv("DATATRACE_TEST_VLOGS")
	if endpoint == "" {
		t.Skip("set DATATRACE_TEST_VLOGS to a disposable VictoriaLogs instance")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s := NewSystemLogs(ctx, endpoint)
	id := "integration-" + time.Now().UTC().Format("20060102150405.000000000")
	s.Bind(id, "source-test")
	s.TableEvent(id, "target-test/demo.items", "completed")
	s.TaskEvent(id, "warn", "private row")
	for ctx.Err() == nil {
		rows, err := s.Recent(ctx, "warn")
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.Task == id {
				if row.Level != "warn" || row.Service != "datatrace" || row.Message != "private row" {
					t.Fatalf("unexpected entry %+v", row)
				}
				matches, err := s.Search(ctx, LogFilter{Task: id, Kind: "task", Query: "demo.items", Source: "source-test", Target: "target-test", Database: "demo", Table: "items"})
				if err != nil {
					t.Fatal(err)
				}
				if len(matches) == 0 {
					continue
				}
				if len(matches) != 1 || matches[0].Task != id {
					t.Fatal(matches)
				}
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("test event missing from VictoriaLogs")
}

func TestSystemLogsBounded(t *testing.T) {
	s := &SystemLogs{queue: make(chan SystemLog, 1)}
	s.TaskEvent("id", "error", "sensitive row content")
	s.TaskEvent("id", "warn", "retry")
	if s.dropped.Load() != 1 || (<-s.queue).Message != "sensitive row content" {
		t.Fatal("expected bounded queue with original messages")
	}
}
func TestSystemLogsFailure(t *testing.T) {
	received := make(chan string, 5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/insert/jsonline" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		received <- string(body)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := NewSystemLogs(ctx, server.URL)
	s.TaskEvent("task", "error", "sensitive value")
	select {
	case raw := <-received:
		if !strings.Contains(raw, "task_id") || !strings.Contains(raw, "sensitive value") {
			t.Fatal("unexpected payload")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("log batch timeout")
	}
	for i := 0; i < 350 && s.dropped.Load() != 2; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if s.dropped.Load() != 2 || s.sent.Load() != 0 || s.retries.Load() != 3 || s.failures.Load() != 4 {
		t.Fatal("incorrect failure counters")
	}
}

func TestLogShutdownRetry(t *testing.T) {
	calls := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		calls <- string(body)
		if len(calls) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	s := NewSystemLogs(ctx, server.URL)
	s.TaskEvent("task", "sync_data", "写入失败: private row")
	cancel()
	s.Wait()
	if len(calls) != 2 || s.sent.Load() != 2 || s.dropped.Load() != 0 {
		t.Fatal("drain or retry failed")
	}
	a, b := <-calls, <-calls
	if a != b || !strings.Contains(a, "private row") {
		t.Fatal("changed retry payload or raw message missing")
	}
}
func TestLogRawMessage(t *testing.T) {
	for _, msg := range []string{"user:private@tcp(localhost:3306)/db", "SELECT private FROM tbl", "password=private", "Error 1062 (23000): Duplicate entry 'private'", "失败: private", "token=private"} {
		s := &SystemLogs{queue: make(chan SystemLog, 1)}
		s.TaskEvent("id", "error", msg)
		if got := (<-s.queue).Message; got != msg {
			t.Fatalf("message changed: %q -> %q", msg, got)
		}
	}
}
