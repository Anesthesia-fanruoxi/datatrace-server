package services

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Use only disposable instances. Keep concurrent tasks off both servers while
// taking a measurement, since binlog movement can change the snapshot width.
func TestParallelFullThroughput(t *testing.T) {
	ports := strings.Split(os.Getenv("DATATRACE_TEST_PORTS"), ",")
	if len(ports) < 2 || os.Getenv("DATATRACE_STRESS") != "1" {
		t.Skip("requires two isolated MySQL servers and stress opt-in")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	schema := "dt_speed_" + privateID()
	var pools []*sql.DB
	var dsn string
	for _, port := range ports[:2] {
		dsn = "root:" + os.Getenv("DATATRACE_TEST_PASSWORD") + "@tcp(127.0.0.1:" + port + ")/?parseTime=true"
		db, err := sql.Open("mysql", dsn)
		must(err)
		defer db.Close()
		_, err = db.ExecContext(ctx, "CREATE DATABASE "+schema)
		must(err)
		defer db.Exec("DROP DATABASE " + schema)
		pools = append(pools, db)
	}
	src, dst := pools[0], pools[1]
	m := DatabaseMapping{SourceDB: schema, TargetDB: schema}
	var tasks []TableSyncTask
	var keys []string
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("t%d", i)
		table := qualified(schema, name)
		_, err := src.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT UNSIGNED PRIMARY KEY,v VARCHAR(100),n INT) ENGINE=InnoDB")
		must(err)
		q := "INSERT INTO " + table + " SELECT ROW_NUMBER() OVER(),REPEAT('x',80),33 FROM information_schema.columns a CROSS JOIN information_schema.columns b LIMIT 100000"
		if i > 0 {
			q = "INSERT INTO " + table + " SELECT * FROM " + qualified(schema, "t0")
		}
		_, err = src.ExecContext(ctx, q)
		must(err)
		m.Tables = append(m.Tables, TableMapping{SourceTable: name, TargetTable: name})
		tasks = append(tasks, TableSyncTask{SourceDB: schema, SourceTable: name, TargetDB: schema, TargetTable: name, BatchSize: 3000})
		keys = append(keys, TableKey(schema, name))
	}
	bus := NewEventBus()
	pm := NewTaskProgressManager(bus)
	engine := NewSyncEngine(pm, bus)
	reader := NewMySQLReader(src)
	writer := NewMySQLWriter(dst)
	maps := []DatabaseMapping{m}
	cfg := &TaskConfig{SyncConfig: SyncConfig{TableExistsStrategy: "drop"}}
	widths := []int{1, 8}
	direct := os.Getenv("DATATRACE_TEST_DIRECT") == "1"
	if direct {
		widths = []int{8}
		writer.directDrop = true
		writer.loadData = os.Getenv("DATATRACE_TEST_LOAD") == "1"
		cfg.SyncConfig.DirectDrop = true
	}
	for _, width := range widths {
		func() {
			id := fmt.Sprint(width)
			pm.InitProgress(id, keys)
			pm.InitTargetProgress(id, "dst", "dst", keys)
			if !direct {
				writer.stages = fullStages{}
			}
			defer writer.stages.cleanup(dsn)
			start := time.Now()
			snap, err := openFullSnapshot(ctx, src, maps, true, width)
			must(err)
			defer snap.close()
			reader.snapshot = snap
			must(NewSyncInitializer(reader, writer).InitAllTargets(ctx, cfg, maps, dsn, id))
			results := engine.SyncTablesParallelForTarget(ctx, reader, writer, tasks, 8, id, "dst", 0, nil, nil)
			elapsed := time.Since(start)
			for _, result := range results {
				must(result.Error)
			}
			stats := pm.performance(id).snapshot()
			var staged int64 = 800000
			if direct {
				staged = 0
			}
			if stats.Staged != staged || stats.Committed != 800000 || stats.Readers != width || stats.CountMS != 0 {
				t.Fatal(stats)
			}
			t.Logf("readers=%d elapsed=%s rows/s=%.0f wait_ms=%.1f commit_ms=%.1f verify_ms=%.1f", width, elapsed, float64(stats.Committed)/elapsed.Seconds(), stats.WaitMS, stats.CommitMS, stats.VerifyMS)
		}()
	}
}
