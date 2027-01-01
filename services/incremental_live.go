package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"encoding/json"
	"fmt"
	"github.com/go-mysql-org/go-mysql/mysql"
	driver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A group keeps its own committed transaction boundary even after other tables join.
type checkpointGroup struct {
	Target, Database, Key, Version string
	Tables                         []string
}

func (t *replicaTarget) group() checkpointGroup {
	g := checkpointGroup{Target: t.id, Database: t.database, Key: t.checkpointID, Version: t.version}
	for k := range t.mapper.routes {
		g.Tables = append(g.Tables, k)
	}
	slices.Sort(g.Tables)
	return g
}
func groupsFor(groups []checkpointGroup, id, name, version string, m *ConsumerMapper) []checkpointGroup {
	if len(groups) == 0 {
		return []checkpointGroup{(&replicaTarget{id: id, database: name, checkpointID: id, version: version, mapper: m}).group()}
	}
	var out []checkpointGroup
	for _, g := range groups {
		if g.Target == id {
			out = append(out, g)
		}
	}
	return out
}
func (g checkpointGroup) subset(m *ConsumerMapper) (*ConsumerMapper, error) {
	sub := &ConsumerMapper{routes: map[string]route{}}
	if len(g.Tables) == 0 {
		return nil, fmt.Errorf("空增量分组")
	}
	for _, k := range g.Tables {
		r, ok := m.routes[k]
		if !ok {
			return nil, fmt.Errorf("增量分组映射无效 %s", k)
		}
		sub.routes[k] = r
		delete(m.routes, k)
	}
	return sub, nil
}

type liveWorker struct {
	sink *replicaTarget
	stop context.CancelFunc
	done chan struct{}
}
type liveTask struct {
	job                atomic.Pointer[liveJob]
	mu                 sync.Mutex
	ctx                context.Context
	cancel             context.CancelFunc
	run                *syncRun
	source             *sql.DB
	dsn, uuid, version string
	cfg                *TaskConfig
	targets            []TargetInfo
	workers            []*liveWorker
	once               sync.Once
	failure            error
}

func (l *liveTask) launch(t *replicaTarget) {
	t.pipe = &pipelineMeter{mode: "direct", started: time.Now()}
	l.run.mu.Lock()
	if l.run.groups == nil {
		l.run.groups = map[string]GroupStats{}
	}
	g := l.run.groups[t.checkpointID]
	g.Task, g.Target, g.Key, g.Tables = t.task, t.id, t.checkpointID, len(t.mapper.routes)
	l.run.groups[t.checkpointID] = g
	l.run.mu.Unlock()
	ctx, stop := context.WithCancel(l.ctx)
	w := &liveWorker{t, stop, make(chan struct{})}
	l.workers = append(l.workers, w)
	go func() {
		defer close(w.done)
		fail := func(err error) { l.once.Do(func() { l.failure = err; l.cancel() }) }
		defer func() {
			if r := recover(); r != nil {
				fail(fmt.Errorf("增量异常 %v", r))
			}
		}()
		if err := t.consume(ctx); err != nil && ctx.Err() == nil {
			fail(err)
		}
	}()
}
func (c *TaskControlService) updateLive(task *models.SyncTask, req *UpdateTaskRequest) (err error) {
	return c.changeLive(task, req, false, false)
}
func (c *TaskControlService) changeLive(task *models.SyncTask, req *UpdateTaskRequest, preview, background bool) (err error) {
	value, ok := c.incrSync.live.Load(task.ID)
	if !ok || task.Status != "running" || task.CurrentStep != "incremental" {
		return fmt.Errorf("仅正在监听增量的任务支持在线调整")
	}
	l := value.(*liveTask)
	if !l.mu.TryLock() {
		return fmt.Errorf("当前任务正在调整，请稍后刷新")
	}
	handedOff := false
	defer func() {
		if !handedOff {
			l.mu.Unlock()
		}
	}()
	if previous := l.job.Load(); previous != nil && previous.status().Phase == "catchup" {
		return fmt.Errorf("新增表还在追赶增量，请稍后再调整")
	}
	if l.ctx.Err() != nil || task.CheckpointPlan != l.version {
		return fmt.Errorf("任务状态已变化，请刷新")
	}
	cfg := req.Config
	if cfg == nil || (req.Mode != "" && req.Mode != task.SyncMode) || (req.SourceID != "" && req.SourceID != task.SourceID) || cfg.SyncConfig != l.cfg.SyncConfig || cfg.Runtime != l.cfg.Runtime {
		return fmt.Errorf("在线调整只能修改任务名称、目标和库表映射，请保留原同步策略")
	}
	ids := cfg.GetTargetIDs()
	if len(ids) == 0 && len(cfg.DatabaseMappings) > 0 {
		ids = []string{task.TargetID}
		if req.TargetID != "" {
			ids[0] = req.TargetID
		}
	}
	var targets []TargetInfo
	for _, id := range ids {
		t, e := c.buildTargetInfo(id)
		if e != nil {
			return e
		}
		for _, old := range l.targets {
			if old.ID == id && old.DSN != t.DSN {
				return fmt.Errorf("目标连接已变化，请先重启任务")
			}
		}
		targets = append(targets, t)
	}
	if err = validatePlan(l.ctx, l.source, cfg, targets); err != nil {
		return err
	}
	count, err := l.preflight(cfg, targets)
	if err != nil || preview {
		return err
	}
	j := &liveJob{state: LiveStatus{Phase: "backfill", Tables: count, Retention: -1}, start: time.Now(), waiting: map[string]mysql.Position{}}
	_ = l.source.QueryRowContext(l.ctx, "SELECT @@GLOBAL.binlog_expire_logs_seconds").Scan(&j.state.Retention)
	l.job.Store(j)
	execute := func() (runErr error) {
		defer func() {
			if r := recover(); r != nil {
				runErr = fmt.Errorf("在线调整异常 %v", r)
			}
			if runErr != nil {
				j.fail(runErr)
				c.incrSync.log(task.ID, "error", "在线调整失败 "+runErr.Error())
			}
		}()
		c.incrSync.log(task.ID, "incremental", "开始在线调整，原表继续同步")
		return l.apply(task, req, targets, j)
	}
	if !background {
		return execute()
	}
	handedOff = true
	go func() { defer l.mu.Unlock(); _ = execute() }()
	return nil
}

func (l *liveTask) preflight(cfg *TaskConfig, targets []TargetInfo) (int, error) {
	count := 0
	for _, target := range targets {
		old := &ConsumerMapper{routes: map[string]route{}}
		for _, w := range l.workers {
			if w.sink.id == target.ID {
				for key, r := range w.sink.mapper.routes {
					old.routes[key] = r
				}
			}
		}
		db, err := sql.Open("mysql", target.DSN)
		if err != nil {
			return 0, err
		}
		defer db.Close()
		for _, d := range cfg.GetEffectiveMappings(target.ID) {
			for _, table := range d.Tables {
				k := TableKey(d.SourceDB, table.SourceTable)
				if r, ok := old.routes[k]; ok && r.db == d.TargetDB && r.table == table.TargetTable {
					if !slices.Equal(r.fields, table.Columns) {
						return 0, fmt.Errorf("修改 %s 字段请指定新目标表名", k)
					}
					continue
				}
				exists, err := NewMySQLWriter(db).TableExists(l.ctx, d.TargetDB, table.TargetTable)
				if err != nil {
					return 0, err
				}
				if exists {
					return 0, fmt.Errorf("目标 %s 的 %s 已存在，请指定新表名", target.Name, qualified(d.TargetDB, table.TargetTable))
				}
				ddl, err := NewMySQLReader(l.source).GetCreateTableDDL(l.ctx, d.SourceDB, table.SourceTable)
				if err != nil {
					return 0, err
				}
				if len(extractDDLReferences(ddl)) > 0 {
					return 0, fmt.Errorf("在线补数不支持含外键的表 %s", k)
				}
				count++
			}
		}
	}
	return count, nil
}

type stagedGroup struct {
	sink      *replicaTarget
	renames   []string
	counts    map[string]opCounts
	temporary []string
}

func (g *stagedGroup) discard() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, name := range g.temporary {
		g.sink.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+name)
	}
	g.sink.db.Close()
}

func (l *liveTask) apply(task *models.SyncTask, req *UpdateTaskRequest, targets []TargetInfo, j *liveJob) error {
	cfg := req.Config
	ctx := l.ctx
	useGTID := cfg.SyncConfig.BinlogPositionMode == "gtid"
	version := planVersion(l.uuid, cfg, targets, useGTID)
	pending := map[string]*ConsumerMapper{}
	for _, t := range targets {
		pending[t.ID] = mapperFor(cfg, t.ID)
	}
	var keep, retire []*liveWorker
	var launch []*replicaTarget
	var manifest []checkpointGroup
	for _, w := range l.workers {
		old := w.sink
		next := pending[old.id]
		retained := &ConsumerMapper{routes: map[string]route{}}
		if next != nil {
			for k, r := range old.mapper.routes {
				n, ok := next.routes[k]
				if !ok || n.db != r.db || n.table != r.table {
					continue
				}
				if !slices.Equal(n.fields, r.fields) {
					return fmt.Errorf("修改 %s 字段时请指定新的目标表名，原表将保留", k)
				}
				retained.routes[k] = r
				delete(next.routes, k)
			}
		}
		if len(retained.routes) == len(old.mapper.routes) {
			keep = append(keep, w)
			manifest = append(manifest, old.group())
			continue
		}
		retire = append(retire, w)
		if len(retained.routes) > 0 {
			t := *old
			t.mapper = retained
			cc, err := canalConfig(l.dsn, retained)
			if err != nil {
				return err
			}
			t.config = cc
			launch = append(launch, &t)
			manifest = append(manifest, t.group())
		}
	}
	var staged []*stagedGroup
	defer func() {
		for _, g := range staged {
			g.discard()
		}
	}()
	for _, target := range targets {
		m := pending[target.ID]
		if len(m.routes) == 0 {
			continue
		}
		g := &stagedGroup{}
		if err := l.prepare(g, target, m, cfg, task.ID, version, j); err != nil {
			if g.sink != nil {
				g.discard()
			}
			return err
		}
		staged = append(staged, g)
		manifest = append(manifest, g.sink.group())
		launch = append(launch, g.sink)
	}
	if len(staged) > 0 {
		goal, _, err := sourcePosition(ctx, l.source)
		if err != nil {
			return err
		}
		for _, g := range staged {
			t := g.sink
			p, gtid, err := t.load(ctx)
			if err != nil {
				return err
			}
			if err = checkBinlog(ctx, l.source, p, gtid, t.useGTID); err != nil {
				return err
			}
			if p.Compare(goal) < 0 {
				j.waiting[t.checkpointID] = goal
				t.job = j
			}
		}
	}
	for _, g := range staged {
		if _, err := g.sink.db.ExecContext(ctx, "RENAME TABLE "+strings.Join(g.renames, ", ")); err != nil {
			return err
		}
		g.temporary = nil
		l.run.svc.metrics.AddOps(g.counts)
		for src, r := range g.sink.mapper.routes {
			sd, st, _ := strings.Cut(src, ".")
			n := g.counts[TableKey(r.db, r.table)]
			b := l.run.svc.metrics.analytics()
			count := BICount{Inserts: n.Insert, Payload: n.Bytes}
			b.record(BIDim{task.ID, task.SourceID, g.sink.id, sd, st, r.db, r.table, "full"}, count)
			if b != nil {
				b.mu.Lock()
				b.meter(biPair{task.ID, g.sink.id}).add(count)
				b.mu.Unlock()
			}
		}
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	groups, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	updates := map[string]any{"config": string(data), "target_id": targets[0].ID, "checkpoint_plan": version, "checkpoint_groups": string(groups), "updated_at": time.Now()}
	if req.Name != "" {
		updates["name"] = req.Name
	}
	res := l.run.svc.db.WithContext(ctx).Model(task).Where("is_running = ? AND status = ? AND checkpoint_plan = ?", true, "running", l.version).Updates(updates)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return fmt.Errorf("任务已变化，请刷新")
	}
	staged = nil
	for _, w := range retire {
		w.stop()
	}
	for _, w := range retire {
		<-w.done
	}
	for _, w := range retire {
		if !slices.ContainsFunc(launch, func(t *replicaTarget) bool { return t.db == w.sink.db }) && !slices.ContainsFunc(keep, func(k *liveWorker) bool { return k.sink.db == w.sink.db }) {
			w.sink.db.Close()
		}
	}
	l.workers = keep
	l.run.mu.Lock()
	for _, w := range retire {
		if !slices.ContainsFunc(launch, func(t *replicaTarget) bool { return t.checkpointID == w.sink.checkpointID }) {
			delete(l.run.groups, w.sink.checkpointID)
		}
	}
	l.run.mu.Unlock()
	snapshot := *cfg
	l.cfg, l.targets, l.version = &snapshot, targets, version
	j.activate(version)
	for _, t := range launch {
		l.launch(t)
	}
	svc := l.run.svc
	svc.restoreProgress(task.ID, cfg, targets)
	svc.log(task.ID, "incremental", "在线配置已生效，新增表从各自快照位点追赶增量，移除表保留数据")
	svc.eventBus.Publish("task.detail", map[string]any{"config_changed": true, "task_id": task.ID, "current_step": "incremental", "status": "running", "is_running": true})
	return nil
}

func (l *liveTask) prepare(g *stagedGroup, target TargetInfo, m *ConsumerMapper, cfg *TaskConfig, id, version string, j *liveJob) error {
	ctx := l.ctx
	parsed, err := driver.ParseDSN(target.DSN)
	if err != nil {
		return err
	}
	parsed.ClientFoundRows = true
	cc, err := canalConfig(l.dsn, m)
	if err != nil {
		return err
	}
	db, err := sql.Open("mysql", parsed.FormatDSN())
	if err != nil {
		return err
	}
	name := cfg.GetEffectiveMappings(target.ID)[0].TargetDB
	t := &replicaTarget{task: id, id: target.ID, database: name, checkpointID: uuid.NewString(), db: db, config: cc, mapper: m, table: qualified(name, checkpointTable), version: version, run: l.run, useGTID: cfg.SyncConfig.BinlogPositionMode == "gtid", skip: cfg.SyncConfig.ErrorStrategy == "skip"}
	g.sink = t
	var server string
	if err = db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&server); err != nil {
		return err
	}
	t.sameServer = server == l.uuid
	writer := NewMySQLWriter(db)
	if err = writer.CreateDatabase(ctx, name); err != nil {
		return err
	}
	if err = ensureCheckpoint(ctx, db, name, t.table); err != nil {
		return err
	}
	if err = l.run.svc.metrics.analytics().prepare(ctx, db, target.ID, name); err != nil {
		return err
	}
	var engine string
	if err = db.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", name, checkpointTable).Scan(&engine); err != nil || engine != "InnoDB" {
		return fmt.Errorf("断点表必须为 InnoDB")
	}
	var delta []DatabaseMapping
	for _, mapping := range cfg.GetEffectiveMappings(target.ID) {
		for _, table := range mapping.Tables {
			if _, ok := m.routes[TableKey(mapping.SourceDB, table.SourceTable)]; !ok {
				continue
			}
			exists, err := writer.TableExists(ctx, mapping.TargetDB, table.TargetTable)
			if err != nil {
				return err
			}
			if exists {
				return fmt.Errorf("在线调整不会覆盖已有目标 %s，请指定新表名", qualified(mapping.TargetDB, table.TargetTable))
			}
			delta = append(delta, DatabaseMapping{SourceDB: mapping.SourceDB, TargetDB: mapping.TargetDB, Tables: []TableMapping{table}})
		}
	}
	snap, err := openSnapshot(ctx, l.source, delta, true)
	if err != nil {
		return err
	}
	defer snap.close()
	reader := NewMySQLReader(l.source)
	reader.snapshot = snap
	progress := NewTaskProgressManager(NewEventBus())
	progress.InitProgress(id, nil)
	progress.InitTargetProgress(id, target.ID, target.Name, t.group().Tables)
	copier := NewSyncEngine(progress, l.run.svc.eventBus)
	g.counts = make(map[string]opCounts)
	copier.staging = j
	copier.SetMetrics(l.run.svc.metrics)
	for _, d := range delta {
		table := d.Tables[0]
		if err = writer.CreateDatabase(ctx, d.TargetDB); err != nil {
			return err
		}
		ddl, err := reader.GetCreateTableDDL(ctx, d.SourceDB, table.SourceTable)
		if err != nil {
			return err
		}
		if len(extractDDLReferences(ddl)) > 0 {
			return fmt.Errorf("在线补数不支持含外键的表 %s", table.SourceTable)
		}
		tmp := "_dt_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		sqlText := replaceTableRef(ddl, d.SourceDB, d.TargetDB, table.SourceTable, tmp)
		if sqlText == ddl {
			return fmt.Errorf("无法生成临时表结构")
		}
		if len(table.Columns) > 0 {
			sqlText = filterDDLColumns(sqlText, table.Columns)
		}
		if _, err = db.ExecContext(ctx, sqlText); err != nil {
			return err
		}
		temp := qualified(d.TargetDB, tmp)
		g.temporary = append(g.temporary, temp)
		g.renames = append(g.renames, temp+" TO "+qualified(d.TargetDB, table.TargetTable))
		j.begin(target.Name + " · " + TableKey(d.SourceDB, table.SourceTable))
		l.run.svc.log(id, "incremental", "正在补数 "+TableKey(d.SourceDB, table.SourceTable))
		result := copier.SyncTableForTarget(ctx, reader, writer, d.SourceDB, table.SourceTable, d.TargetDB, tmp, table.Columns, cfg.Runtime.BatchSize, id, target.ID, cfg.SyncConfig.TableTimeoutMinutes, nil, nil)
		if result.Error != nil {
			return result.Error
		}
		g.counts[TableKey(d.TargetDB, table.TargetTable)] = opCounts{Insert: result.SyncedRows, Bytes: result.Payload}
		j.complete()
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = t.saveBaseline(ctx, tx, snap.pos, snap.gtid); err != nil {
		return err
	}
	return tx.Commit()
}
