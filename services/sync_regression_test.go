package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"datatrace/utils"
	"encoding/json"
	"fmt"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
	gm "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDecodeAndMap(t *testing.T) {
	tbl := &schema.Table{Schema: "s", Name: "t", PKColumns: []int{0}, Columns: []schema.TableColumn{{Name: "id"}, {Name: "v"}}}
	ev := &canal.RowsEvent{Table: tbl, Action: "update", Rows: [][]any{{1, 10}, {1, 11}, {2, nil}, {2, 21}}}
	var rows []*BinlogEvent
	err := decodeRows(ev, route{fields: []string{"v"}}, func(e *BinlogEvent) error { rows = append(rows, e); return nil })
	if err != nil || len(rows) != 2 || rows[1].OldData["v"] != nil || rows[1].Data["v"] != 21 || len(rows[1].Keys) != 0 || len(rows[0].Data) != 1 {
		t.Fatal(rows, err)
	}
	ev.Rows = ev.Rows[:3]
	if decodeRows(ev, route{}, nil) == nil {
		t.Fatal("expected malformed update")
	}
}
func TestTaskIsolation(t *testing.T) {
	m := NewTaskExecutionManager()
	ctx, _ := m.Register("a")
	other, _ := m.Register("b")
	defer m.Unregister("b")
	defer m.Unregister("a")
	if _, err := m.Register("a"); err == nil {
		t.Fatal("duplicate task")
	}
	if err := m.setPause("a", true, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	ch := make(chan error, 1)
	go func() { ch <- waitForResume(ctx) }()
	select {
	case <-ch:
		t.Fatal("pause ignored")
	case <-time.After(10 * time.Millisecond):
	}
	if err := waitForResume(other); err != nil {
		t.Fatal(err)
	}
	if err := m.setPause("a", false, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := <-ch; err != nil {
		t.Fatal(err)
	}
}

func TestTaskExecutionShutdownCause(t *testing.T) {
	m := NewTaskExecutionManager()
	ctx, err := m.Register("shutdown")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-ctx.Done()
		m.Unregister("shutdown")
	}()
	m.ShutdownAll()
	if context.Cause(ctx) != ErrAppShutdown {
		t.Fatalf("expected shutdown cause, got %v", context.Cause(ctx))
	}

	if _, err := m.Register("late"); err != ErrAppShutdown {
		t.Fatal("registered during shutdown")
	}
	m = NewTaskExecutionManager()
	ctx, err = m.Register("manual")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-ctx.Done()
		m.Unregister("manual")
	}()
	if !m.Cancel("manual") {
		t.Fatal("manual cancel did not find task")
	}
	if context.Cause(ctx) != ErrTaskStopped {
		t.Fatalf("expected manual stop cause, got %v", context.Cause(ctx))
	}
}

// Use only three disposable MySQL servers. Each test owns unique databases.
func TestMySQLSync(t *testing.T) {
	ports := strings.Split(os.Getenv("DATATRACE_TEST_PORTS"), ",")
	if len(ports) != 3 {
		t.Skip("set DATATRACE_TEST_PORTS and DATATRACE_TEST_PASSWORD for isolated MySQL")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var dbs []*sql.DB
	var dsns []string
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	src := "src" + suffix
	meta := "meta" + suffix
	for _, p := range ports {
		dsn := "root:" + os.Getenv("DATATRACE_TEST_PASSWORD") + "@tcp(127.0.0.1:" + p + ")/"
		db, err := sql.Open("mysql", dsn+"?parseTime=true&timeout=3s")
		must(err)
		must(db.Ping())
		defer db.Close()
		dbs = append(dbs, db)
		dsns = append(dsns, dsn)
	}
	exec := func(db *sql.DB, q string) { t.Helper(); _, err := db.Exec(q); must(err) }
	create := func(db *sql.DB, name string) { exec(db, "CREATE DATABASE "+ident(name)) }
	create(dbs[0], src)
	defer dbs[0].Exec("DROP DATABASE " + ident(src))
	create(dbs[0], meta)
	defer dbs[0].Exec("DROP DATABASE " + ident(meta))
	orm, err := gorm.Open(gm.Open(dsns[0]+meta+"?parseTime=true"), &gorm.Config{})
	must(err)
	pool, _ := orm.DB()
	defer pool.Close()
	must(orm.AutoMigrate(&models.SyncTask{}))
	table := src + ".items"
	exec(dbs[0], "CREATE TABLE "+table+" (id int primary key, v int)")
	exec(dbs[0], "INSERT INTO "+table+" VALUES(1,10),(2,20),(3,30),(4,40),(5,NULL)")
	exec(dbs[0], "CREATE TABLE "+src+".pairs(a int,b int,v int,PRIMARY KEY(a,b))")
	exec(dbs[0], "INSERT INTO "+src+".pairs VALUES(1,1,1),(1,2,2),(1,3,3),(2,1,4),(2,2,5)")
	if os.Getenv("DATATRACE_STRESS") == "1" {
		exec(dbs[0], "INSERT INTO "+src+".pairs SELECT 10+ROW_NUMBER() OVER(),1,55 FROM information_schema.columns a CROSS JOIN information_schema.columns b LIMIT 100000")
	}
	exec(dbs[0], "CREATE TABLE "+src+".heap(v int)")
	exec(dbs[0], "INSERT INTO "+src+".heap VALUES(1),(1),(1),(1),(1)")
	var targets []TargetInfo
	var cfg TaskConfig
	cfg.Runtime = RuntimeConfig{BatchSize: 2, Workers: 3}
	if os.Getenv("DATATRACE_STRESS") == "1" {
		cfg.Runtime.BatchSize = 1024
	}
	cfg.SyncConfig.TableExistsStrategy = "drop"
	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("dst%d%s", i, suffix)
		create(dbs[i], name)
		defer dbs[i].Exec("DROP DATABASE " + ident(name))
		targets = append(targets, TargetInfo{ID: name, Name: name, DSN: dsns[i] + "?parseTime=true"})
		tbl := TableMapping{SourceTable: "items", TargetTable: "copy_items", Selected: true}
		if i == 2 {
			tbl.Columns = []string{"v"}
			tbl.TargetTable = "projected"
		}
		tables := []TableMapping{tbl}
		if i == 1 {
			tables = append(tables, TableMapping{SourceTable: "pairs", TargetTable: "pairs", Selected: true}, TableMapping{SourceTable: "heap", TargetTable: "heap", Selected: true})
		}
		cfg.Targets = append(cfg.Targets, TargetConfig{TargetID: name, DatabaseMappings: []DatabaseMapping{{SourceDB: src, TargetDB: name, Tables: tables}}})
	}
	bus := NewEventBus()
	pm := NewTaskProgressManager(bus)
	full := NewFullSyncStarter(orm, NewSyncEngine(pm, bus), pm, bus, nil)
	svc := NewIncrementalSync(orm, bus, nil, full, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	save := func(id string) {
		data, err := json.Marshal(cfg)
		must(err)
		must(orm.Create(&models.SyncTask{ID: id, Name: id, Config: string(data), SourceID: "s", TargetID: targets[0].ID, SyncMode: "incremental"}).Error)
	}
	if os.Getenv("DATATRACE_STRESS") == "1" {
		t.Log("100005 rows, composite PK, 1024 per batch")
	}
	// A later commit must not be visible to any pooled snapshot reader.
	func() {
		views, err := openFullSnapshot(ctx, dbs[0], cfg.GetEffectiveMappings(targets[0].ID), true, 3)
		must(err)
		defer views.close()
		if len(views.all) != 3 {
			t.Fatal("parallel snapshots not opened")
		}
		exec(dbs[0], "INSERT INTO "+src+".heap VALUES (77)")
		defer dbs[0].Exec("DELETE FROM " + src + ".heap WHERE v=77")
		for _, tx := range views.all {
			var n int
			must(tx.QueryRow("SELECT COUNT(*) FROM " + src + ".heap").Scan(&n))
			if n != 5 {
				t.Fatal("snapshot moved", n)
			}
		}
	}()
	dbs[0].SetMaxOpenConns(2)
	single, err := openFullSnapshot(ctx, dbs[0], cfg.GetEffectiveMappings(targets[0].ID), true, 3)
	must(err)
	if len(single.all) != 1 {
		t.Fatal("limited pool did not fall back")
	}
	single.close()
	dbs[0].SetMaxOpenConns(0)
	a := targets[0].ID + ".copy_items"
	b := targets[1].ID + ".projected"
	val := func(i int, q string) string {
		var v string
		if err := dbs[i].QueryRow(q).Scan(&v); err != nil {
			return err.Error()
		}
		return v
	}
	expect := func(i int, q, want string) {
		t.Helper()
		if got := val(i, q); got != want {
			t.Fatalf("%s got %s want %s", q, got, want)
		}
	}
	for _, mode := range []string{"drop", "direct", "truncate", "delete"} {
		cfg.SyncConfig.TableExistsStrategy = mode
		cfg.SyncConfig.DirectDrop = mode == "direct"
		if cfg.SyncConfig.DirectDrop {
			cfg.SyncConfig.TableExistsStrategy = "drop"
			if os.Getenv("DATATRACE_STRESS") != "1" {
				cfg.Runtime.BatchSize = 1
			}
			exec(dbs[1], "INSERT INTO "+a+" VALUES (99,999)")
		} else if mode == "truncate" {
			cfg.Runtime.BatchSize = 2
			if os.Getenv("DATATRACE_STRESS") == "1" {
				cfg.Runtime.BatchSize = 1024
			}
		}
		save(mode)
		must(full.StartFullSync(ctx, mode, dsns[0], targets))
		expect(2, "SELECT COUNT(*) FROM "+b, "5")
		expect(1, "SELECT COUNT(*) FROM "+targets[0].ID+".pairs", val(0, "SELECT COUNT(*) FROM "+src+".pairs"))
		expect(1, "SELECT COUNT(*) FROM "+targets[0].ID+".heap", "5")
		if pm.GetProgress(mode).CompletedTables != 4 {
			t.Fatal("incorrect progress")
		}
		stats := pm.performance(mode).snapshot()
		want := pm.GetProgress(mode).SyncedRows
		if mode == "direct" {
			expect(1, "SELECT COUNT(*) FROM "+a+" WHERE id=99", "0")
			if stats.Staged != 0 {
				t.Fatal(stats)
			}
		}
		if stats == nil || stats.Readers != 3 || stats.ReadRows != want || stats.Written != want || stats.Committed != want || stats.ReadBytes == 0 || stats.ReadBytes != stats.WriteBytes || stats.ReadMS <= 0 || stats.WriteMS <= 0 || stats.VerifyMS <= 0 || stats.CommitMS <= 0 {
			t.Fatalf("unexpected performance counters for %d rows: %+v", want, stats)
		}
		t.Log(mode, "OK")
	}
	exec(dbs[1], "CREATE TRIGGER "+targets[0].ID+".mutate BEFORE INSERT ON "+a+" FOR EACH ROW SET NEW.v=42")
	save("mismatch")
	if full.StartFullSync(ctx, "mismatch", dsns[0], targets) == nil {
		t.Fatal("same-count corruption not detected")
	}
	expect(1, "SELECT COUNT(*) FROM "+a, "0")
	if p := pm.performance("mismatch").snapshot(); p == nil || p.Written-p.Committed < 5 {
		t.Fatalf("rollback counted as committed: %+v", p)
	}
	exec(dbs[1], "DROP TRIGGER "+targets[0].ID+".mutate")
	cfg.SyncConfig.SyncStructureOnly = true
	cfg.Targets[0].DatabaseMappings[0].Tables[0].SourceTable = "absent"
	save("bad")
	if full.StartFullSync(ctx, "bad", dsns[0], targets) == nil {
		t.Fatal("missing table reported success")
	}
	cfg.Targets[0].DatabaseMappings[0].Tables[0].SourceTable = "items"
	cfg.SyncConfig.TableExistsStrategy = "structure_only"
	save("schema")
	must(full.StartFullSync(ctx, "schema", dsns[0], targets))
	expect(2, "SELECT COUNT(*) FROM "+b, "0")
	cfg.SyncConfig.SyncStructureOnly = false
	cfg.SyncConfig.TableExistsStrategy = "append"
	save("append")
	must(full.StartFullSync(ctx, "append", dsns[0], targets))
	expect(2, "SELECT COUNT(*) FROM "+b, "5")
	for _, mode := range []string{"position", "gtid"} {
		cfg.SyncConfig.BinlogPositionMode = mode
		cfg.SyncConfig.TableExistsStrategy = "drop"
		save(mode)
		var stop context.CancelFunc
		var done chan error
		start := func() {
			sub, c := context.WithCancel(ctx)
			stop = c
			done = make(chan error, 1)
			go func() { done <- svc.Start(sub, mode, &cfg, dsns[0], targets) }()
		}
		wait := func(i int, q, want string) {
			t.Helper()
			for n := 0; n < 1200; n++ {
				select {
				case err := <-done:
					t.Fatalf("unexpected exit: %v", err)
				default:
				}
				if val(i, q) == want {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
			expect(i, q, want)
		}
		finish := func() {
			stop()
			select {
			case err := <-done:
				if err != context.Canceled {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("stop blocked")
			}
		}
		start()
		wait(0, "select current_step from "+meta+".sync_tasks where id='"+mode+"'", "incremental")
		exec(dbs[0], "UPDATE "+table+" SET v=v+1 WHERE id IN(1,2)")
		exec(dbs[0], "DELETE FROM "+table+" WHERE id=5")
		exec(dbs[0], "INSERT INTO "+table+" VALUES(6,60)")
		wait(1, "SELECT GROUP_CONCAT(CONCAT(id,'=',v) ORDER BY id) FROM "+a, "1=11,2=21,3=30,4=40,6=60")
		wait(2, "SELECT GROUP_CONCAT(v ORDER BY v) FROM "+b, "11,21,30,40,60")
		expect(2, "SELECT COUNT(*) FROM "+b, "5")
		finish()
		exec(dbs[1], "INSERT INTO "+a+" VALUES(99,999)")
		exec(dbs[0], "UPDATE "+table+" SET v=70 WHERE id=6")
		start()
		wait(1, "SELECT v FROM "+a+" WHERE id=6", "70")
		wait(2, "SELECT count(*) FROM "+b+" WHERE v=70", "1")
		expect(1, "SELECT v FROM "+a+" WHERE id=99", "999")
		if mode == "gtid" {
			if os.Getenv("DATATRACE_STRESS") == "1" {
				startTime := time.Now()
				exec(dbs[0], "INSERT INTO "+table+" SELECT 1000+ROW_NUMBER() OVER(),1234 FROM information_schema.columns a CROSS JOIN information_schema.columns b LIMIT 10001")
				for i, q := range []string{a, b} {
					wait(i+1, "SELECT COUNT(*) FROM "+q+" WHERE v=1234", "10001")
				}
				t.Log("10001 row transaction delivered to two targets", time.Since(startTime))
			}
			exec(dbs[0], "ALTER TABLE "+table+" ADD COLUMN extra INT NULL")
			wait(1, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='"+targets[0].ID+"' AND table_name='copy_items' AND column_name='extra'", "1")
			exec(dbs[0], "UPDATE "+table+" SET extra=45 WHERE id=1")
			wait(1, "SELECT extra FROM "+a+" WHERE id=1", "45")
			exec(dbs[0], "TRUNCATE TABLE "+table)
			wait(1, "SELECT COUNT(*) FROM "+a, "0")
			wait(2, "SELECT COUNT(*) FROM "+b, "0")
		} else {
			exec(dbs[1], "INSERT INTO "+a+" VALUES(8,800)")
			tx, err := dbs[0].Begin()
			must(err)
			_, err = tx.Exec("INSERT INTO " + table + " VALUES(7,77)")
			must(err)
			_, err = tx.Exec("INSERT INTO " + table + " VALUES(8,88)")
			must(err)
			must(tx.Commit())
			wait(2, "SELECT COUNT(*) FROM "+b+" WHERE v IN (77,88)", "2")
			time.Sleep(200 * time.Millisecond)
			expect(1, "SELECT COUNT(*) FROM "+a+" WHERE id=7", "0")
			exec(dbs[1], "DELETE FROM "+a+" WHERE id=8")
			wait(1, "SELECT COUNT(*) FROM "+a+" WHERE id IN (7,8)", "2")
			expect(2, "SELECT COUNT(*) FROM "+b+" WHERE v IN (77,88)", "2")
			exec(dbs[0], "DELETE FROM "+table+" WHERE id IN (7,8)")
			wait(1, "SELECT COUNT(*) FROM "+a+" WHERE id IN (7,8)", "0")
		}
		finish()
		t.Log(mode, "resume OK")
		if mode == "gtid" {
			break
		}
		exec(dbs[0], "DELETE FROM "+table+" WHERE id=6")
		exec(dbs[0], "UPDATE "+table+" SET v=v-1 WHERE id IN(1,2)")
		exec(dbs[0], "INSERT INTO "+table+" VALUES(5,NULL)")
	}

	must(orm.AutoMigrate(&models.DataSource{}))
	crypto := utils.NewCryptoService([]byte("12345678901234567890123456789012"))
	pw, err := crypto.Encrypt(os.Getenv("DATATRACE_TEST_PASSWORD"))
	must(err)
	for i, id := range []string{"s", targets[0].ID, targets[1].ID} {
		port, err := strconv.Atoi(ports[i])
		must(err)
		must(orm.Create(&models.DataSource{ID: id, Name: id, Type: "mysql", Host: "127.0.0.1", Port: port, Username: "root", Password: pw}).Error)
	}
	mgr := NewTaskExecutionManager()
	defer mgr.ShutdownAll()
	ctl := NewTaskControlService(orm, NewTaskService(orm), NewCredentialService(orm, crypto), nil, mgr, full, svc, bus, nil, nil)
	waitFor := func(query, want string, i int) {
		t.Helper()
		for n := 0; n < 150; n++ {
			if val(i, query) == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		expect(i, query, want)
	}
	cfg.SyncConfig = SyncConfig{TableExistsStrategy: "drop", ErrorStrategy: "stop"}
	cfg.Targets = cfg.Targets[:1]
	cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{{SourceTable: "items", TargetTable: "one", Selected: true}}
	save("one")
	cfg.Targets[0].DatabaseMappings[0].Tables[0].TargetTable = "two"
	cfg.SyncConfig.ErrorStrategy = "skip"
	save("two")
	cfg.Targets[0].DatabaseMappings[0].Tables[0].TargetTable = "paused_copy"
	save("pause")
	exec(dbs[0], "UPDATE "+meta+".sync_tasks SET sync_mode='full' WHERE id='pause'")
	exec(dbs[0], "INSERT INTO "+table+" VALUES(1,1,NULL)")
	must(ctl.Start("one"))
	must(ctl.Start("two"))
	waitFor("SELECT count(*) FROM "+meta+".sync_tasks WHERE id IN ('one','two') AND current_step='incremental' AND status='running'", "2", 0)
	must(ctl.Start("pause"))
	must(ctl.Pause("pause"))
	time.Sleep(100 * time.Millisecond)
	expect(0, "SELECT status FROM "+meta+".sync_tasks WHERE id='pause'", "paused")
	mgr.ShutdownAll()
	expect(0, "SELECT status FROM "+meta+".sync_tasks WHERE id='one'", "running")
	exec(dbs[1], "INSERT INTO "+targets[0].ID+".one VALUES(99,99,NULL)")
	exec(dbs[0], "UPDATE "+table+" SET v=9 WHERE id=1")
	mgr = NewTaskExecutionManager()
	defer mgr.ShutdownAll()
	ctl = NewTaskControlService(orm, NewTaskService(orm), NewCredentialService(orm, crypto), nil, mgr, full, svc, bus, nil, nil)
	must(ctl.RecoverRunningTasks())
	expect(0, "SELECT status FROM "+meta+".sync_tasks WHERE id='pause'", "paused")
	must(ctl.Resume("pause"))
	waitFor("SELECT status FROM "+meta+".sync_tasks WHERE id='pause'", "completed", 0)
	// 重启后继续全量会重建快照，读取停机期间修改的新值。
	expect(1, "SELECT v FROM "+targets[0].ID+".paused_copy", "9")
	waitFor("SELECT v FROM "+targets[0].ID+".one WHERE id=1", "9", 1)
	expect(1, "SELECT v FROM "+targets[0].ID+".one WHERE id=99", "99")
	exec(dbs[1], "DELETE FROM "+targets[0].ID+".one WHERE id=99")
	exec(dbs[0], "UPDATE "+table+" SET v=1 WHERE id=1")
	waitFor("SELECT v FROM "+targets[0].ID+".one WHERE id=1", "1", 1)
	must(ctl.Stop("one"))
	must(ctl.RecoverRunningTasks())
	if mgr.IsRunning("one") || mgr.IsRunning("pause") {
		t.Fatal("restarted inactive task")
	}
	exec(dbs[1], "INSERT INTO "+targets[0].ID+".two VALUES(3,333,NULL)")
	exec(dbs[0], "INSERT INTO "+table+" VALUES(2,2,NULL),(3,3,NULL)")
	exec(dbs[0], "INSERT INTO "+table+" VALUES(4,4,NULL)")
	waitFor("SELECT COUNT(*) FROM "+targets[0].ID+".two WHERE id=4", "1", 1)
	expect(1, "SELECT COUNT(*) FROM "+targets[0].ID+".two WHERE id=2", "0")
	expect(1, "SELECT COUNT(*) FROM "+targets[0].ID+".one", "1")
	must(ctl.Stop("two"))
	must(ctl.Start("one"))
	waitFor("SELECT COUNT(*) FROM "+targets[0].ID+".one", "4", 1)
	must(ctl.Stop("one"))
	for _, mode := range []string{"position", "gtid"} {
		id := "live" + mode
		dest := targets[0].ID + "."
		cfg.SyncConfig = SyncConfig{TableExistsStrategy: "drop", ErrorStrategy: "stop", BinlogPositionMode: mode}
		base := TableMapping{SourceTable: "items", TargetTable: id, Selected: true}
		extra := TableMapping{SourceTable: "pairs", TargetTable: id + "_pairs", Selected: true}
		cfg.Targets = cfg.Targets[:1]
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{base}
		save(id)
		must(ctl.Start(id))
		ready := "SELECT count(*) FROM " + meta + ".sync_tasks WHERE id='" + id + "' AND current_step='incremental' AND status='running'"
		waitFor(ready, "1", 0)
		update := func() error { _, e := ctl.taskSvc.Update(id, &UpdateTaskRequest{Config: &cfg}); return e }
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{base, {SourceTable: "pairs", TargetTable: "one", Selected: true}}
		if update() == nil {
			t.Fatal("overwrote existing destination")
		}
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{base, extra, {SourceTable: "heap", TargetTable: id + "_heap", Selected: true}}
		started := make(chan struct{}, 1)
		bus.Subscribe("task.log", func(x any) {
			m := x.(map[string]any)
			if m["task_id"] == id && m["message"] == "正在补数 "+src+".pairs" {
				select {
				case started <- struct{}{}:
				default:
				}
			}
		})
		task, err := ctl.taskSvc.GetByID(id)
		must(err)
		req := &UpdateTaskRequest{Config: &cfg, ExpectedPlan: task.CheckpointPlan}
		must(ctl.OnlineChange(id, req, true))
		if _, ok := ctl.LiveStatuses()[id]; ok {
			t.Fatal("preview started a job")
		}
		expect(1, "SELECT count(*) FROM information_schema.tables WHERE table_schema='"+targets[0].ID+"' AND table_name='"+extra.TargetTable+"'", "0")
		must(ctl.OnlineChange(id, req, false))
		select {
		case <-started:

		case <-time.After(10 * time.Second):
			t.Fatal("backfill timeout")
		}
		exec(dbs[0], "UPDATE "+table+" SET v=v+1 WHERE id=1")
		exec(dbs[0], "INSERT INTO "+src+".pairs VALUES(999999,1,123)")
		waitFor("SELECT v FROM "+dest+id+" WHERE id=1", val(0, "SELECT v FROM "+table+" WHERE id=1"), 1)
		for n := 0; n < 300; n++ {
			job := ctl.LiveStatuses()[id]
			if job.Phase == "failed" {
				t.Fatal(job.Error)
			}
			if job.Phase == "normal" && job.Completed == 2 {
				break
			}
			if n == 299 {
				t.Fatalf("job did not catch up %+v", job)
			}
			time.Sleep(50 * time.Millisecond)
		}
		waitFor("SELECT count(*) FROM "+dest+extra.TargetTable+" WHERE a=999999", "1", 1)
		must(ctl.Stop(id))
		exec(dbs[0], "UPDATE "+src+".pairs SET v=321 WHERE a=999999")
		must(ctl.Start(id))
		waitFor(ready, "1", 0)
		waitFor("SELECT v FROM "+dest+extra.TargetTable+" WHERE a=999999", "321", 1)
		if p := pm.GetProgress(id); len(p.TargetStats) != 1 || p.TargetStats[0].TotalTables != 3 {
			t.Fatal("invalid progress after restart")
		}
		if _, e := ctl.taskSvc.Update(id, &UpdateTaskRequest{Config: &cfg, ExpectedPlan: "stale"}); e == nil {
			t.Fatal("accepted stale configuration")
		}
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{extra}
		cfg.Targets = append(cfg.Targets, TargetConfig{TargetID: targets[1].ID, DatabaseMappings: []DatabaseMapping{{SourceDB: src, TargetDB: targets[1].ID, Tables: []TableMapping{base}}}})
		must(update())
		old := val(1, "SELECT v FROM "+dest+id+" WHERE id=1")
		exec(dbs[0], "UPDATE "+table+" SET v=v+1 WHERE id=1")
		exec(dbs[0], "DELETE FROM "+src+".pairs WHERE a=999999")
		waitFor("SELECT count(*) FROM "+dest+extra.TargetTable+" WHERE a=999999", "0", 1)
		waitFor("SELECT v FROM "+targets[1].ID+"."+id+" WHERE id=1", val(0, "SELECT v FROM "+table+" WHERE id=1"), 2)
		expect(1, "SELECT v FROM "+dest+id+" WHERE id=1", old)
		cfg.Targets = cfg.Targets[:1]
		must(update())
		extra.Columns = []string{"a", "b"}
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{extra}
		if update() == nil {
			t.Fatal("overwrote existing projection")
		}
		base.TargetTable = id + "_project"
		base.Columns = []string{"id", "v"}
		cfg.Targets[0].DatabaseMappings[0].Tables = []TableMapping{base}
		must(update())
		exec(dbs[0], "UPDATE "+table+" SET v=v+1 WHERE id=1")
		waitFor("SELECT v FROM "+dest+base.TargetTable+" WHERE id=1", val(0, "SELECT v FROM "+table+" WHERE id=1"), 1)
		expect(1, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='"+targets[0].ID+"' AND table_name='"+base.TargetTable+"'", "2")
		must(ctl.Stop(id))
		t.Log(mode, "live add, remove, multi-target and resume OK")
	}
	if len(mgr.GetRunningTasks()) != 0 {
		t.Fatal("task not removed")
	}
	p, _, err := sourcePosition(ctx, dbs[0])
	must(err)
	p.Name = "binlog.000000"
	if checkBinlog(ctx, dbs[0], p, "", false) == nil {
		t.Fatal("missing log accepted")
	}
	t.Log("parallel tasks, stop isolation, pause/resume and skip OK")
}

func TestCanceledSnapshotWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := MySQLReader{snapshot: &readSnapshot{pool: make(chan *sql.Tx)}}
	if _, err := r.GetRowCount(ctx, "test", "test"); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestFullReaderCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := &MySQLReader{snapshot: &readSnapshot{pool: make(chan *sql.Tx)}}
	_, err := reader.scanFull(ctx, "unused", nil, nil, []string{"v"}, 1, func([][]any) error { t.Fatal("unexpected write"); return nil })
	if err != context.Canceled {
		t.Fatal(err)
	}
}
