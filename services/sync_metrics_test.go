package services

import (
	"errors"
	"testing"
	"time"
)

func TestCommittedAndSkippedMetrics(t *testing.T) {
	m := NewSyncMetrics()
	r := route{db: "shop", table: "products"}
	for _, err := range []error{nil, errors.New("conflict")} {
		ops := make(transactionOps)
		for _, action := range []string{"insert", "update", "update", "delete"} {
			ops.record(r, action)
		}
		ops.finish(m, err)
	}
	now := time.Now()
	stats := m.WriteStats(now)
	if stats.Totals != (WriteOperationCounts{Insert: 1, Update: 2, Delete: 1, Skipped: 4}) || len(stats.Tables) != 1 || stats.Tables[0].Table != "shop.products" {
		t.Fatalf("%+v", stats)
	}
	today, _, _, _ := m.Snapshot(now)
	if today != 4 {
		t.Fatal(today)
	}
}

func TestMetricsMinuteWindow(t *testing.T) {
	m := NewSyncMetrics()
	now := time.Date(2026, 2, 1, 0, 1, 30, 0, time.UTC)
	for i := 0; i <= 6; i++ {
		b := &minuteBucket{}
		b.add("a.b", opCounts{Update: 60})
		m.minutes[now.Unix()/60-int64(i)] = b
	}
	stats := m.WriteStats(now)
	today, yesterday, _, _ := m.Snapshot(now)
	if stats.Rates.Update != 1 || stats.Totals.Update != 120 || today != 120 || yesterday != 300 {
		t.Fatal(stats, today, yesterday)
	}
}

func TestKafkaReplayDropsUncommittedPrefix(t *testing.T) {
	old := &BinlogEvent{Type: "insert"}
	fresh := &BinlogEvent{Type: "update"}
	buf := []*BinlogEvent{old}
	buf = kafkaEnvelope{First: true, Events: []*BinlogEvent{fresh}}.appendRows(buf)
	buf = kafkaEnvelope{Events: []*BinlogEvent{old}}.appendRows(buf)
	if len(buf) != 2 || buf[0] != fresh || buf[1] != old {
		t.Fatal(buf)
	}
}
