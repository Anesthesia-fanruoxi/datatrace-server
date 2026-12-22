package services

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSystemLogsBounded(t *testing.T) {
	s := &SystemLogs{queue: make(chan SystemLog, 1)}
	s.TaskEvent("id", "error", "sensitive row content")
	s.TaskEvent("id", "warn", "retry")
	if s.dropped.Load() != 1 || strings.Contains((<-s.queue).Message, "sensitive") {
		t.Fatal("expected bounded queue with sanitized messages")
	}
}
func TestSystemLogsFailure(t *testing.T) {
	received := make(chan string, 1)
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
		if !strings.Contains(raw, "task_id") || strings.Contains(raw, "sensitive") {
			t.Fatal("unexpected payload")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("log batch timeout")
	}
	for i := 0; i < 100 && s.dropped.Load() != 2; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if s.dropped.Load() != 2 || s.sent.Load() != 0 {
		t.Fatal("incorrect failure counters")
	}
}
