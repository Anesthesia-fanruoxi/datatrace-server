package services

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestBICounts(t *testing.T) {
	var s biSummary
	s.addBucket(biBucket{BIDim: BIDim{Phase: "full"}, BICount: BICount{Inserts: 10, Skipped: 1}})
	s.addBucket(biBucket{BIDim: BIDim{Phase: "incremental"}, BICount: BICount{Inserts: 2, Deletes: 3, Updates: 5, Failed: 2, Retries: 1}})
	if s.Rows != 20 || s.Full != 10 || s.Incremental != 10 || s.Skipped != 1 || s.Failed != 2 || s.Retries != 1 {
		t.Fatal(s)
	}
}
func TestBICheckBounds(t *testing.T) {
	for _, v := range []CheckRequest{{Mode: "bad"}, {Mode: "content", FromID: "0 OR 1"}, {Mode: "count", FromID: "123", ToID: "12"}, {Mode: "count", IntervalMinutes: -1}} {
		if validateCheck(v) == nil {
			t.Fatal(v)
		}
	}
	if err := validateCheck(CheckRequest{Mode: "content", FromID: "-1", ToID: "18446744073709551615"}); err != nil {
		t.Fatal(err)
	}
	if (biRow{nil}).digest() == (biRow{[]byte{}}).digest() {
		t.Fatal("NULL and empty values differ")
	}
}
func TestBIKafkaMessageOffsets(t *testing.T) {
	k := &KafkaService{flows: map[string]*KafkaFlow{}}
	f := k.flowLocked("topic", "task", "target", "group")
	f.ConsumedOffset = 100
	f.ProducedOffset = 104
	k.RecordConsumed("topic", 103, 2, "task", "target", "group")
	if f.ConsumedMessages != 3 || f.Consumed != 1 || f.Lag != 2 {
		t.Fatal(f)
	}
	k.RecordConsumed("topic", 105, 1, "task", "target", "group")
	if f.ConsumedMessages != 5 || f.Lag != 0 {
		t.Fatal(f)
	}
}
func TestBIPerformance(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.FormValue("query"), `task_id="demo"`) {
			t.Error("missing task filter")
		}
		w.Write([]byte(`{"status":"success","data":{"result":[{"metric":{"field":"consumed"},"values":[[20,"2"],[10,"8"]]},{"metric":{"field":"produced"},"values":[[10,"2"],[20,"4"]]},{"metric":{"field":"lag"},"values":[[20,"20"],[10,"60"]]}]}}`))
	}))
	defer srv.Close()
	b := BI{vm: srv.URL}
	result, err := b.Performance(context.Background(), 0, 20000, "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	pts := result.([]map[string]float64)
	if len(pts) != 2 || pts[0]["eta_seconds"] != 10 || pts[0]["time"] != 10000 {
		t.Fatal(pts)
	}
	if _, ok := pts[1]["eta_seconds"]; ok {
		t.Fatal("growing backlog has no ETA")
	}
}

// Optional integration test. Create and remove only a new randomly named database.
func TestBIMySQL(t *testing.T) {
	dsn := os.Getenv("DATATRACE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set DATATRACE_TEST_MYSQL_DSN for the isolated MySQL test")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ParseTime = true
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	name := "dt_bi_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	exec("CREATE DATABASE " + ident(name))
	defer exec("DROP DATABASE " + ident(name))
	cfg.DBName = name
	meta, err := gorm.Open(mysql.Open(cfg.FormatDSN()))
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := meta.DB()
	defer pool.Close()
	if err = meta.AutoMigrate(&biBucket{}, &biReceipt{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	b := &BI{db: meta, drains: map[biSource]bool{}, meters: map[biPair]*biMeter{}}
	if err = b.prepare(ctx, db, "test", name); err != nil {
		t.Fatal(err)
	}
	for _, tbl := range []string{"src", "dst"} {
		exec("CREATE TABLE " + qualified(name, tbl) + "(id BIGINT PRIMARY KEY,v VARCHAR(16)) ENGINE=InnoDB")
	}
	exec("INSERT INTO " + qualified(name, "src") + " VALUES (9000000001,'A'),(9000000002,'B')")
	bus := NewEventBus()
	engine := NewSyncEngine(NewTaskProgressManager(bus), bus)
	m := NewSyncMetrics()
	m.bi = b
	engine.SetMetrics(m)
	writer := NewMySQLWriter(db)
	writer.biDatabase = name
	writer.biSourceID = "src"
	run := func() *SyncTableResult {
		return engine.SyncTableForTarget(ctx, NewMySQLReader(db), writer, name, "src", name, "dst", nil, 2, "test", "dst", 1, nil, nil)
	}
	// A failed outbox insert must roll back the data too.
	writer.biDatabase = ""
	if r := run(); r.Error == nil {
		t.Fatal("expected missing outbox failure")
	}
	writer.biDatabase = name
	if r := run(); r.Error != nil || r.SyncedRows != 2 {
		t.Fatal(r)
	}
	table := qualified(name, biOutbox)
	var id, raw string
	if err = db.QueryRow("SELECT id,payload FROM "+table).Scan(&id, &raw); err != nil {
		t.Fatal(err)
	}
	var items []biBucket
	if err = json.Unmarshal([]byte(raw), &items); err != nil {
		t.Fatal(err)
	}
	// Simulate a restart after the management transaction, before target acknowledgment.
	if err = meta.Create(&biReceipt{ID: id}).Error; err != nil {
		t.Fatal(err)
	}
	if err = mergeBI(meta, items); err != nil {
		t.Fatal(err)
	}
	if err = b.drainDB(ctx, db, name); err != nil {
		t.Fatal(err)
	}
	if err = b.drainDB(ctx, db, name); err != nil {
		t.Fatal(err)
	}
	var rows []biBucket
	if err = meta.Find(&rows).Error; err != nil || len(rows) != 3 {
		t.Fatal(err, rows)
	}
	for _, v := range rows {
		if v.Inserts != 2 || v.Phase != "full" || v.Transactions != 1 {
			t.Fatal(v)
		}
	}
	// Direct DROP loads publish one outbox record per non-empty data commit.
	exec("TRUNCATE TABLE " + qualified(name, "dst"))
	exec("INSERT INTO " + qualified(name, "src") + " VALUES(3,'C'),(4,'D'),(5,'E')")
	writer.directDrop = true
	result := engine.SyncTableForTarget(ctx, NewMySQLReader(db), writer, name, "src", name, "dst", nil, 1, "direct", "dst", 1, nil, nil)
	if result.Error != nil || result.SyncedRows != 5 {
		t.Fatal(result)
	}
	var batches int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&batches); err != nil || batches != 2 {
		t.Fatal(err, batches)
	}
	if err := b.drainDB(ctx, db, name); err != nil {
		t.Fatal(err)
	}
	var direct []biBucket
	if err := meta.Where("task_id=?", "direct").Find(&direct).Error; err != nil || len(direct) != 3 {
		t.Fatal(err, direct)
	}
	for _, v := range direct {
		if v.Inserts != 5 || v.Transactions != 2 {
			t.Fatal(v)
		}
	}

}

// Exercise a real table replacement, including an error after private commits.
func TestFullPublishMySQL(t *testing.T) {
	dsn := os.Getenv("DATATRACE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := driver.ParseDSN(dsn)
	must(err)
	cfg.ParseTime = true
	db, err := sql.Open("mysql", cfg.FormatDSN())
	must(err)
	defer db.Close()
	exec := func(q string) { t.Helper(); _, err := db.Exec(q); must(err) }
	schema := "dt_pub_" + privateID()
	exec("CREATE DATABASE " + schema)
	defer exec("DROP DATABASE " + schema)
	cfg.DBName = schema
	meta, err := gorm.Open(mysql.Open(cfg.FormatDSN()))
	must(err)
	pool, err := meta.DB()
	must(err)
	defer pool.Close()
	must(meta.AutoMigrate(&biBucket{}, &biReceipt{}))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	b := &BI{db: meta, drains: map[biSource]bool{}, meters: map[biPair]*biMeter{}}
	must(b.prepare(ctx, db, "dst", schema))
	src, dst := schema+".source_rows", schema+".visible_rows"
	exec("CREATE TABLE " + src + " (id INT PRIMARY KEY,v VARCHAR(100),x VARBINARY(10)) ENGINE=InnoDB")
	exec("CREATE TABLE " + dst + " LIKE " + src)
	exec("INSERT INTO " + dst + " VALUES(1,'old',NULL)")
	exec("INSERT INTO " + src + " VALUES(-1000000,'',NULL),(1000000,NULL,0x00FF),(0,'a',0x00),(-500000,'b',NULL),(500000,'c',''),(600000,'d',NULL)")
	count := func(q string, want int64) {
		t.Helper()
		var n int64
		must(db.QueryRow(q).Scan(&n))
		if n != want {
			t.Fatalf("%s got %d want %d", q, n, want)
		}
	}
	bus := NewEventBus()
	pm := NewTaskProgressManager(bus)
	engine := NewSyncEngine(pm, bus)
	metrics := NewSyncMetrics()
	metrics.bi = b
	engine.SetMetrics(metrics)
	key := TableKey(schema, "source_rows")
	writer := NewMySQLWriter(db)
	writer.biDatabase = schema
	writer.biSourceID = "src"
	mappings := []DatabaseMapping{{SourceDB: schema, TargetDB: schema, Tables: []TableMapping{{SourceTable: "source_rows", TargetTable: "visible_rows"}}}}
	run := func(id string, batch int) *SyncTableResult {
		pm.InitProgress(id, []string{key})
		pm.InitTargetProgress(id, "dst", "dst", []string{key})
		reader := NewMySQLReader(db)
		reader.snapshot, err = openFullSnapshot(ctx, db, mappings, true, 8)
		must(err)
		defer reader.snapshot.close()
		if len(reader.snapshot.all) != 8 {
			t.Fatal(reader.snapshot.note)
		}
		cols, err := reader.GetColumns(ctx, schema, "source_rows")
		must(err)
		parts, err := reader.scanRanges(ctx, src, cols, []string{"id"})
		must(err)
		if len(parts) != 4 {
			t.Fatal(parts)
		}
		writer.stages = fullStages{}
		defer writer.stages.cleanup(dsn)
		init := NewSyncInitializer(reader, writer)
		must(init.InitAllTargets(ctx, &TaskConfig{SyncConfig: SyncConfig{TableExistsStrategy: "drop"}}, mappings, dsn, id))
		stage := writer.stages[key]
		if stage == nil {
			t.Fatal("missing private table")
		}
		count("SELECT COUNT(*) FROM "+dst+" WHERE v='old'", 1)
		if id == "corrupt" {
			exec("CREATE TRIGGER " + schema + ".mutate BEFORE INSERT ON " + schema + "." + stage.private + " FOR EACH ROW SET NEW.v='wrong'")
		}
		start := time.Now()
		result := engine.SyncTableForTarget(ctx, reader, writer, schema, "source_rows", schema, "visible_rows", nil, batch, id, "dst", 1, nil, nil)
		t.Logf("%s %.0f rows/s %+v", id, float64(result.SyncedRows)/time.Since(start).Seconds(), pm.performance(id).snapshot())
		return result
	}
	result := run("corrupt", 1)
	if result.Error == nil || !strings.Contains(result.Error.Error(), "内容校验不一致") {
		t.Fatal(result)
	}
	stats := pm.performance("corrupt").snapshot()
	if stats.Staged < 4 || stats.Committed != 0 {
		t.Fatal(stats)
	}
	count("SELECT COUNT(*) FROM "+dst+" WHERE v='old'", 1)
	count("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='"+schema+"' AND table_name LIKE '_dt_%'", 0)
	want := int64(6)
	batch := 1
	if os.Getenv("DATATRACE_STRESS") == "1" {
		exec("INSERT INTO " + src + " SELECT ROW_NUMBER() OVER(),REPEAT('x',80),0xFF FROM information_schema.columns a CROSS JOIN information_schema.columns b LIMIT 400000")
		want += 400000
		batch = 3000
	}
	result = run("publish", batch)
	must(result.Error)
	stats = pm.performance("publish").snapshot()
	if stats.Staged != want || stats.Committed != want || stats.CountMS != 0 || result.TotalRows != want {
		t.Fatal(stats)
	}
	count("SELECT COUNT(*) FROM "+dst, want)
	count("SELECT COUNT(*) FROM "+dst+" WHERE v='old'", 0)
	count("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='"+schema+"' AND table_comment='DataTrace full receipt v1'", 1)
	must(b.drainDB(ctx, db, schema))
	must(b.drainDB(ctx, db, schema))
	var buckets []biBucket
	must(meta.Find(&buckets).Error)
	if len(buckets) != 3 {
		t.Fatal(buckets)
	}
	for _, v := range buckets {
		if v.Inserts != want || v.Transactions < 2 {
			t.Fatal(v)
		}
	}
}
