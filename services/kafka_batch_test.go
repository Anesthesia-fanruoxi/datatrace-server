package services

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"datatrace/config"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/twmb/franz-go/pkg/kadm"
	gmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestKafkaBatchSafety(t *testing.T) {
	prev := mysql.Position{Name: "bin.000001", Pos: 40}
	n := int64(1)
	env := kafkaEnvelope{Previous: &kafkaPos{prev.Name, 40}, RowCount: &n}
	if env.validateCommit(prev, 1) != nil || env.validateCommit(prev, 0) == nil {
		t.Fatal("row count")
	}
	env.Previous.Pos++
	if env.validateCommit(prev, 1) == nil {
		t.Fatal("missing transaction")
	}
	if (kafkaEnvelope{}).validateCommit(prev, 2) != nil {
		t.Fatal("legacy commit")
	}
	row := func(id int) *BinlogEvent {
		return &BinlogEvent{Type: "insert", Table: "a", Data: map[string]any{"id": id}}
	}
	a := kafkaInsert{offset: 2, events: []*BinlogEvent{row(1), row(2)}}
	b := kafkaInsert{offset: 4, events: []*BinlogEvent{row(3)}}
	if !mergeableInserts(a.events) || mergeableInserts(nil) || mergeableInserts(make([]*BinlogEvent, kafkaMergeRows+1)) {
		t.Fatal("row eligibility")
	}
	a.events[1].Type = "update"
	if mergeableInserts(a.events) {
		t.Fatal("mixed operations")
	}
	a.events[1].Type = "insert"
	a.events[1].Data = map[string]any{"other": 2}
	if mergeableInserts(a.events) {
		t.Fatal("mixed columns")
	}
	a.events[1] = row(2)
	if !a.compatible(b) {
		t.Fatal("same schema")
	}
	b.events[0].Table = "other"
	if a.compatible(b) {
		t.Fatal("mixed tables")
	}
	b.events[0].Table = "a"
	calls := 0
	err := flushKafkaInserts([]kafkaInsert{a, b}, func(events []*BinlogEvent, end kafkaInsert, count int) error {
		calls++
		if calls == 1 {
			if end.offset != 4 || count != 2 || len(events) != 3 || events[1] != a.events[1] || events[2] != b.events[0] {
				t.Fatal("batch boundary")
			}
			return batchInsertFailure{errors.New("duplicate")}
		}
		if count != 1 || end.offset != int64(calls-1)*2 || len(events) != 4-calls || events[0] != end.events[0] {
			t.Fatal("fallback order")
		}
		return nil
	})
	if calls != 3 || err != nil {
		t.Fatal(calls, err)
	}
	calls = 0
	err = flushKafkaInserts([]kafkaInsert{a, b}, func([]*BinlogEvent, kafkaInsert, int) error { calls++; return context.DeadlineExceeded })
	if calls != 1 || err == nil {
		t.Fatal("retried uncertain commit")
	}
}

// Opt-in integration test against compose.test.yaml and the local Kafka broker.
func TestKafkaBatchLocal(t *testing.T) {
	for _, size := range []int{1, 50, 200} {
		t.Run(fmt.Sprintf("rows%d", size), func(t *testing.T) { testKafkaBatchLocal(t, size, false) })
	}
	t.Run("strict", func(t *testing.T) { testKafkaBatchLocal(t, 50, true) })
}
func testKafkaBatchLocal(t *testing.T, size int, strict bool) {
	pass := os.Getenv("DATATRACE_BATCH_TEST_PASSWORD")
	if pass == "" {
		t.Skip("local demo only")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	name := fmt.Sprintf("dt_batch_test_%d", time.Now().UnixNano())
	dsn := "dt_demo:" + pass + "@tcp(127.0.0.1:23307)/"
	admin, err := sql.Open("mysql", dsn)
	check(err)
	defer admin.Close()
	var server int
	check(admin.QueryRow("SELECT @@server_id").Scan(&server))
	if server != 102 {
		t.Fatal("expected local demo target A")
	}
	_, err = admin.Exec("CREATE DATABASE " + name)
	check(err)
	defer func() {
		if _, e := admin.Exec("DROP DATABASE " + name); e != nil {
			t.Error(e)
		}
	}()
	db, err := sql.Open("mysql", dsn+name)
	check(err)
	defer db.Close()
	parallel := size == 50
	if !parallel {
		db.SetMaxOpenConns(1)
	}
	for _, q := range []string{
		"CREATE TEMPORARY TABLE cats(id int PRIMARY KEY, parent_id int, name varchar(80), sort_no int, KEY(parent_id))",
		"CREATE TEMPORARY TABLE cp LIKE shop._datatrace_checkpoint",
		"INSERT INTO cp VALUES ('test','group1','v','bin.000001',4,'',0)",
		"CREATE TEMPORARY TABLE _datatrace_bi_outbox(id char(36) PRIMARY KEY,payload longtext)",
		"CREATE TEMPORARY TABLE cdc_producer_states(id varchar(191) PRIMARY KEY,task_id varchar(64),group_key varchar(128),plan char(64),topic varchar(255),bin_file varchar(255),bin_pos bigint,gt_id longtext,updated_at datetime(3))",
	} {
		if parallel {
			q = strings.Replace(q, "CREATE TEMPORARY TABLE", "CREATE TABLE", 1)
		}
		_, err = db.Exec(q)
		check(err)
	}
	meta, err := gorm.Open(gmysql.New(gmysql.Config{Conn: db}), &gorm.Config{})
	check(err)
	ks := NewKafkaService(config.KafkaConfig{Brokers: []string{"127.0.0.1:29092"}, StrictTransactions: strict, InsertWorkers: 4, ParallelTarget: name + ".cats"})
	ks.Start()
	defer ks.Close()
	check(ks.EnsureTopic(ctx, name))
	defer func() {
		if _, e := kadm.NewClient(ks.admin).DeleteTopic(context.Background(), name); e != nil {
			t.Error(e)
		}
	}()
	metrics := NewSyncMetrics()
	defer metrics.Close()
	metrics.bi = &BI{meters: map[biPair]*biMeter{}}
	s := &replicaTarget{db: db, task: "test", id: "target", checkpointID: "group1", version: "v", table: "cp", database: name, mapper: &ConsumerMapper{routes: map[string]route{TableKey("shop", "cats"): {db: name, table: "cats"}}}, run: &syncRun{groups: map[string]GroupStats{}, svc: &IncrementalSync{db: meta, kafka: ks, metrics: metrics}}}
	l := &kafkaProducerListener{ctx: ctx, sink: s, ks: ks, topic: name, queue: make(chan kafkaWrite), previous: mysql.Position{Name: "bin.000001", Pos: 4}}
	s.pipe = &pipelineMeter{}
	if (s.newInsertQueue(ctx) != nil) != (parallel && !strict) {
		t.Fatal("parallel eligibility")
	}
	if parallel && !strict {
		testInsertBarrier(t, ctx, s)
	}
	reader, writer := make(chan error, 1), make(chan error, 1)
	go func() { reader <- s.readKafka(ctx, name) }()
	go func() {
		e := l.writeBatches()
		writer <- e
		if e != nil {
			cancel()
		}
	}()
	const total = 30000
	start := time.Now()
	for end := size; end <= total; end += size {
		events := make([]*BinlogEvent, 0, size)
		for i := end - size + 1; i <= end; i++ {
			ev := &BinlogEvent{Database: "shop", Table: "cats", Type: "insert", Data: map[string]any{"id": i, "parent_id": i % 100, "name": fmt.Sprintf("test-%d", i), "sort_no": i % 300}}
			events = append(events, ev)
		}
		check(l.publishRows(events, true))
		l.rows = int64(size)
		l.xid = true
		check(l.OnPosSynced(&replication.EventHeader{Timestamp: 1700000000}, mysql.Position{Name: "bin.000001", Pos: uint32(end + 4)}, nil, false))
	}
	close(l.queue)
	check(<-writer)
	published := time.Since(start)
	for {
		select {
		case err := <-reader:
			t.Fatalf("consumer: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
		off, e := s.loadKafkaOffset(ctx)
		check(e)
		if off == int64(2*total/size) {
			break
		}
	}
	elapsed := time.Since(start)
	t.Logf("%d rows, publish %v, applied %v (%.0f rows/s)", total, published, elapsed, total/elapsed.Seconds())
	var commits int
	check(db.QueryRow("SELECT COUNT(*) FROM _datatrace_bi_outbox").Scan(&commits))
	if strict && commits != total/size || !strict && (commits >= total/size || commits*((kafkaMergeRows/size)*size) < total) {
		t.Fatal("commit count", commits)
	}
	for q, want := range map[string]int{"SELECT COUNT(*) FROM cats WHERE name=CONCAT('test-',id) AND parent_id=id%100 AND sort_no=id%300": total, "SELECT bin_pos FROM cp": total + 4, "SELECT bin_pos FROM cdc_producer_states": total + 4, "SELECT SUM(JSON_EXTRACT(payload,'$[0].transactions')) FROM _datatrace_bi_outbox": total / size} {
		var got int
		check(db.QueryRow(q).Scan(&got))
		if got != want {
			t.Fatal(q, got)
		}
	}
	// Replay the last transaction. Only the Kafka offset may advance.
	for _, value := range []string{`{"kind":"row","first":true,"events":[{"type":"insert","database":"shop","table":"cats","data":{"id":1}}]}`, fmt.Sprintf(`{"kind":"commit","pos":{"name":"bin.000001","pos":%d}}`, total+4)} {
		_, e := ks.ProduceSync(ctx, name, []byte(value))
		check(e)
	}
	for {
		off, e := s.loadKafkaOffset(ctx)
		check(e)
		if off == int64(2*total/size)+2 {
			break
		}
		select {
		case e := <-reader:
			t.Fatal(e)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	if e := <-reader; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

func testInsertBarrier(t *testing.T, ctx context.Context, s *replicaTarget) {
	t.Helper()
	batch := func(id int) []kafkaInsert {
		var out []kafkaInsert
		for i := id; i < id+2; i++ {
			out = append(out, kafkaInsert{events: []*BinlogEvent{{Type: "insert", Database: "shop", Table: "cats", Data: map[string]any{"id": float64(i)}}}, offset: int64(i), pos: mysql.Position{Name: "bin.000001", Pos: uint32(4 + i)}})
		}
		return out
	}
	q := s.newInsertQueue(ctx)
	defer q.abort()
	if err := q.submit(batch(1), 2); err != nil {
		t.Fatal(err)
	}
	if q.keys(batch(2), 2) != nil {
		t.Fatal("overlapping key accepted")
	}
	if err := q.submit(batch(3), 2); err != nil {
		t.Fatal(err)
	}
	<-q.jobs[1].done
	if err := q.jobs[1].err; err != nil {
		t.Fatal(err)
	}
	assertEmpty := func() {
		var n, off int
		if err := s.db.QueryRow("SELECT (SELECT COUNT(*) FROM cats), kafka_offset FROM cp").Scan(&n, &off); err != nil || n != 0 || off != 0 {
			t.Fatal(n, off, err)
		}
	}
	assertEmpty()
	// Simulate a failure at the head after the second worker has executed SQL.
	<-q.jobs[0].done
	q.jobs[0].err = errors.New("injected insert failure")
	stop := errors.New("serial retry")
	q.serial = func(_ []*BinlogEvent, end kafkaInsert, count int) error {
		assertEmpty()
		if end.offset != 2 || count != 2 {
			t.Fatal("out of order")
		}
		return stop
	}
	if err := q.drain(); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	assertEmpty()
	if err := q.submit(batch(1), 2); err != nil {
		t.Fatal(err)
	}
	q.abort()
	assertEmpty()
}
