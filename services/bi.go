package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"log"
	"sort"
	"strings"
	"sync"
	"time"
)

// BIDim identifies one mapping. Do not put table names in VM labels.
type BIDim struct {
	TaskID      string `json:"task_id" gorm:"size:36;index"`
	SourceID    string `json:"source_id" gorm:"size:36"`
	TargetID    string `json:"target_id" gorm:"size:36"`
	SourceDB    string `json:"source_db" gorm:"size:64"`
	SourceTable string `json:"source_table" gorm:"size:64"`
	TargetDB    string `json:"target_db" gorm:"size:64"`
	TargetTable string `json:"target_table" gorm:"size:64"`
	Phase       string `json:"phase" gorm:"size:16"`
}
type BICount struct {
	Inserts      int64 `json:"insert"`
	Updates      int64 `json:"update"`
	Deletes      int64 `json:"delete"`
	Skipped      int64 `json:"skipped"`
	Failed       int64 `json:"failed"`
	Duplicates   int64 `json:"duplicates" gorm:"not null;default:0"`
	Retries      int64 `json:"retries"`
	DDL          int64 `json:"ddl" gorm:"column:ddl_count"`
	Payload      int64 `json:"bytes"`
	Transactions int64 `json:"transactions"`
}

func (c BICount) rows() int64 { return c.Inserts + c.Updates + c.Deletes }
func (c *BICount) add(x BICount) {
	c.Inserts += x.Inserts
	c.Updates += x.Updates
	c.Deletes += x.Deletes
	c.Skipped += x.Skipped
	c.Failed += x.Failed
	c.Retries += x.Retries
	c.Duplicates += x.Duplicates
	c.DDL += x.DDL
	c.Payload += x.Payload
	c.Transactions += x.Transactions
}

type biBucket struct {
	Period  int    `gorm:"primaryKey;autoIncrement:false" json:"-"`
	Stamp   int64  `gorm:"primaryKey;autoIncrement:false" json:"time"`
	Mapping string `gorm:"primaryKey;size:36" json:"-"`
	BIDim   `gorm:"embedded"`
	BICount `gorm:"embedded"`
}
type biReceipt struct {
	ID        string `gorm:"primaryKey;size:36"`
	CreatedAt time.Time
}
type biConfig struct {
	ID   string `gorm:"primaryKey;size:50"`
	Body string `gorm:"type:text"`
}
type BIAlert struct {
	ID      uint   `json:"id"`
	TaskID  string `json:"task_id" gorm:"size:36"`
	Kind    string `json:"kind" gorm:"size:32"`
	Message string `json:"message"`
	Time    int64  `json:"time" gorm:"index"`
}
type biSource struct{ Target, DB string }
type biWindow struct{ minute, count int64 }
type BI struct {
	ctl      *TaskControlService
	db       *gorm.DB
	configMu sync.Mutex
	failures map[string]biWindow
	vm       string
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.Mutex
	drains   map[biSource]bool
	meters   map[biPair]*biMeter
	notified map[string]time.Time
	settings map[string]int
	rules    map[string]float64
	checkMu  sync.Mutex
}

func NewBI(ctl *TaskControlService, m *SyncMetrics, vm string) (*BI, error) {
	b := &BI{ctl: ctl, db: ctl.db, failures: map[string]biWindow{}, vm: strings.TrimRight(vm, "/"), drains: map[biSource]bool{}, meters: map[biPair]*biMeter{}, notified: map[string]time.Time{}, settings: map[string]int{"minutes": 31, "hours": 180, "days": 1095, "checks": 180, "repairs": 365, "alerts": 90, "error_logs": 90}, rules: map[string]float64{"lag": 1000, "latency_ms": 5000, "skipped": 1, "failed": 1, "difference": 1}}
	if err := b.db.AutoMigrate(&biError{}, &biBucket{}, &biReceipt{}, &biConfig{}, &BIAlert{}, &biCheck{}, &biDiff{}, &biRepair{}); err != nil {
		return nil, err
	}
	var cfg []biConfig
	if err := b.db.Find(&cfg).Error; err != nil {
		return nil, err
	}
	for _, v := range cfg {
		switch v.ID {
		case "settings":
			json.Unmarshal([]byte(v.Body), &b.settings)
		case "rules":
			json.Unmarshal([]byte(v.Body), &b.rules)
		}
	}
	b.ctx, b.cancel = context.WithCancel(context.Background())
	m.bi = b
	if ctl.logSvc != nil {
		ctl.logSvc.archive.Store(b)
	}
	return b, nil
}
func (b *BI) Start() {
	b.db.Model(&biCheck{}).Where("status = ?", "running").Updates(map[string]any{"status": "interrupted", "message": "服务重启，请重新校验"})
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		i := 0
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-tick.C:
				if i%15 == 0 {
					b.schedule()
					b.discover()
				}
				if i%1800 == 0 {
					b.prune()
				}
				i++
				b.drainAll()
				b.evaluate()
			}
		}
	}()
}
func (b *BI) Close() { b.cancel(); b.wg.Wait() }
func (b *BI) discover() {
	var tasks []models.SyncTask
	if b.db.WithContext(b.ctx).Find(&tasks).Error != nil {
		return
	}
	for _, t := range tasks {
		var cfg TaskConfig
		if json.Unmarshal([]byte(t.Config), &cfg) != nil {
			continue
		}
		ids := cfg.GetTargetIDs()
		if len(ids) == 0 {
			ids = []string{t.TargetID}
		}
		var groups []checkpointGroup
		if t.CheckpointGroups != "" {
			_ = json.Unmarshal([]byte(t.CheckpointGroups), &groups)
		}
		b.mu.Lock()
		for _, id := range ids {
			mappings := cfg.GetEffectiveMappings(id)
			if len(mappings) > 0 {
				b.drains[biSource{id, mappings[0].TargetDB}] = true
			}
			b.meter(biPair{t.ID, id})
		}
		for _, g := range groups {
			b.drains[biSource{g.Target, g.Database}] = true
		}
		b.mu.Unlock()
	}
}

const biOutbox = "_datatrace_bi_outbox"

func (b *BI) prepare(ctx context.Context, db *sql.DB, target, name string) error {
	if b == nil {
		return nil
	}
	_, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+qualified(name, biOutbox)+" (id char(36) PRIMARY KEY, payload longtext NOT NULL, queued_at timestamp(6) DEFAULT CURRENT_TIMESTAMP(6), KEY(queued_at)) ENGINE=InnoDB COMMENT='DataTrace BI v1'")
	if err == nil {
		var ok int
		if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=? AND table_comment='DataTrace BI v1' AND engine='InnoDB'", name, biOutbox).Scan(&ok); err != nil || ok != 1 {
			return fmt.Errorf("BI 事务表名称冲突或不可用")
		}
		b.mu.Lock()
		b.drains[biSource{target, name}] = true
		b.mu.Unlock()
	}
	return err
}
func (m *SyncMetrics) analytics() *BI {
	if m == nil {
		return nil
	}
	return m.bi
}
func (s *replicaTarget) stageBI(ctx context.Context, tx *sql.Tx, ops transactionOps, skipped error, ddl string, transactions int64) error {
	b := s.run.svc.metrics.analytics()
	if b == nil || (len(ops) == 0 && ddl == "") {
		return nil
	}
	if ddl != "" {
		if ops == nil {
			ops = make(transactionOps)
		}
		if _, ok := ops[ddl]; !ok {
			ops[ddl] = opCounts{}
		}
	}
	data := make([]biBucket, 0, len(ops))
	stamp := time.Now().UnixMilli()
	for src, r := range s.mapper.routes {
		key := TableKey(r.db, r.table)
		c, ok := ops[key]
		if !ok {
			continue
		}
		sd, st, _ := strings.Cut(src, ".")
		d := BIDim{s.task, s.run.sourceID, s.id, sd, st, r.db, r.table, "incremental"}
		n := BICount{Inserts: c.Insert, Updates: c.Update, Deletes: c.Delete, Payload: c.Bytes}
		if skipped != nil {
			n = BICount{Skipped: c.total()}
		}
		if ddl == key {
			n.DDL = 1
		}
		data = append(data, biBucket{Stamp: stamp, BIDim: d, BICount: n})
	}
	if len(data) == 0 {
		return nil
	}
	sort.Slice(data, func(i, j int) bool { return data[i].TargetTable < data[j].TargetTable })
	data[0].Transactions = transactions
	return queueBI(ctx, tx, s.database, data)
}
func queueBI(ctx context.Context, tx *sql.Tx, database string, data []biBucket) error {
	return queueBITo(ctx, tx, database, biOutbox, data)
}
func queueBITo(ctx context.Context, tx *sql.Tx, database, table string, data []biBucket) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+qualified(database, table)+" (id,payload) VALUES (?,?)", uuid.NewString(), raw)
	return err
}
func (b *BI) drainAll() {
	b.mu.Lock()
	var sources []biSource
	for k := range b.drains {
		sources = append(sources, k)
	}
	b.mu.Unlock()
	for _, s := range sources {
		if b.ctx.Err() != nil {
			return
		}
		if err := b.drain(s); err != nil && b.ctx.Err() == nil {
			log.Printf("BI 汇总 %s/%s 失败: %v", s.Target, s.DB, err)
		}
	}
}
func (b *BI) drain(s biSource) error {
	ctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
	defer cancel()
	dsn, err := b.ctl.buildDSN(s.Target)
	if err != nil {
		return err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	return b.drainDB(ctx, db, s.DB)
}
func (b *BI) drainDB(ctx context.Context, db *sql.DB, database string) error {
	table := qualified(database, biOutbox)
	var err error
	var exists int
	if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_comment='DataTrace BI v1' AND table_schema=? AND table_name=?", database, biOutbox).Scan(&exists); err != nil || exists == 0 {
		return err
	}
	if err := b.drainFullReceipts(ctx, db, database); err != nil {
		return err
	}
	return b.drainTable(ctx, db, table)
}
func (b *BI) drainTable(ctx context.Context, db *sql.DB, table string) error {
	for batch := 0; batch < 10; batch++ {
		// Lock each batch until its receipt and summaries are durable. On a crash
		// the next worker either sees an outstanding receipt or an empty queue.
		target, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return err
		}
		defer target.Rollback()
		rows, err := target.QueryContext(ctx, "SELECT id,payload FROM "+table+" ORDER BY queued_at LIMIT 500 FOR UPDATE")
		if err != nil {
			return err
		}
		pending := map[string][]biBucket{}
		ids := []string{}
		args := []any{}
		for rows.Next() {
			var id string
			var raw []byte
			if err = rows.Scan(&id, &raw); err != nil {
				rows.Close()
				return err
			}
			var items []biBucket
			if err = json.Unmarshal(raw, &items); err != nil {
				rows.Close()
				return err
			}
			pending[id] = items
			ids = append(ids, id)
			args = append(args, id)
		}
		rows.Close()
		if err = rows.Err(); err != nil || len(ids) == 0 {
			return err
		}
		err = b.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var done []biReceipt
			if e := tx.Where("id IN ?", ids).Find(&done).Error; e != nil {
				return e
			}
			for _, r := range done {
				delete(pending, r.ID)
			}
			receipts := []biReceipt{}
			var items []biBucket
			for id, v := range pending {
				receipts = append(receipts, biReceipt{ID: id})
				items = append(items, v...)
			}
			if len(receipts) == 0 {
				return nil
			}
			if e := tx.Create(&receipts).Error; e != nil {
				return e
			}
			return mergeBI(tx, items)
		})
		if err != nil {
			return err
		}
		if _, err = target.ExecContext(ctx, "DELETE FROM "+table+" WHERE id IN ("+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+")", args...); err != nil {
			return err
		}
		if err = target.Commit(); err != nil {
			return err
		}
		if err = b.db.WithContext(ctx).Where("id IN ?", ids).Delete(&biReceipt{}).Error; err != nil {
			return err
		}
		if len(ids) < 500 {
			return nil
		}
	}
	return nil
}
func mergeBI(tx *gorm.DB, items []biBucket) error {
	type key struct {
		p  int
		t  int64
		id string
	}
	group := map[key]*biBucket{}
	for _, v := range items {
		raw, _ := json.Marshal(v.BIDim)
		id := uuid.NewSHA1(uuid.NameSpaceOID, raw).String()
		tm := time.UnixMilli(v.Stamp)
		for _, period := range []int{60, 3600, 86400} {
			stamp := tm.Truncate(time.Duration(period) * time.Second)
			if period == 86400 {
				stamp = time.Date(tm.Year(), tm.Month(), tm.Day(), 0, 0, 0, 0, tm.Location())
			}
			k := key{period, stamp.UnixMilli(), id}
			if group[k] == nil {
				group[k] = &biBucket{Period: period, Stamp: k.t, Mapping: id, BIDim: v.BIDim}
			}
			group[k].BICount.add(v.BICount)
		}
	}
	list := make([]biBucket, 0, len(group))
	for _, v := range group {
		list = append(list, *v)
	}
	if len(list) == 0 {
		return nil
	}
	sort.Slice(list, func(i, j int) bool {
		a, c := list[i], list[j]
		if a.Period != c.Period {
			return a.Period < c.Period
		}
		if a.Stamp != c.Stamp {
			return a.Stamp < c.Stamp
		}
		return a.Mapping < c.Mapping
	})
	updates := map[string]any{}
	for _, col := range []string{"inserts", "updates", "deletes", "skipped", "failed", "duplicates", "retries", "ddl_count", "payload", "transactions"} {
		updates[col] = gorm.Expr(col + "+VALUES(" + col + ")")
	}
	return tx.Clauses(clause.OnConflict{DoUpdates: clause.Assignments(updates)}).CreateInBatches(list, 100).Error
}
func (b *BI) record(d BIDim, n BICount) {
	if b == nil {
		return
	}
	if d.SourceID == "" {
		var task models.SyncTask
		b.db.Select("source_id").Where("id=?", d.TaskID).Take(&task)
		d.SourceID = task.SourceID
	}
	if err := mergeBI(b.db, []biBucket{{Stamp: time.Now().UnixMilli(), BIDim: d, BICount: n}}); err != nil {
		log.Printf("BI 写入失败: %v", err)
	}
}
func (b *BI) alert(task, kind string, value float64, msg string) {
	b.mu.Lock()
	key := task + kind
	threshold := b.rules[kind]
	if threshold <= 0 || value < threshold || time.Since(b.notified[key]) < time.Minute {
		b.mu.Unlock()
		return
	}
	b.notified[key] = time.Now()
	b.mu.Unlock()
	b.ctl.logSvc.Emit(SystemLog{Task: task, Level: "error", Kind: "alert", Category: kind, Message: fmt.Sprintf("%s · %.2f", msg, value)})
	b.db.Create(&BIAlert{TaskID: task, Kind: kind, Time: time.Now().UnixMilli(), Message: fmt.Sprintf("%s · %.2f", msg, value)})
}
func (ops transactionOps) payload(r route, e *BinlogEvent) {
	k := TableKey(r.db, r.table)
	c := ops[k]
	c.Bytes += rowBytes(e.Data)
	ops[k] = c
}
func (s *replicaTarget) retryBI() {
	if b := s.run.svc.metrics.analytics(); b != nil {
		b.failure(BIDim{TaskID: s.task, SourceID: s.run.sourceID, TargetID: s.id, Phase: "incremental"}, true)
	}
}
func (b *BI) failure(d BIDim, retry bool) {
	n := BICount{Failed: 1}
	if retry {
		n.Retries = 1
	}
	b.mu.Lock()
	b.meter(biPair{d.TaskID, d.TargetID}).add(n)
	now := time.Now().Unix() / 60
	v := b.failures[d.TaskID]
	if v.minute != now {
		v = biWindow{minute: now}
	}
	v.count++
	b.failures[d.TaskID] = v
	b.mu.Unlock()
	b.record(d, n)
	b.alert(d.TaskID, "failed", float64(v.count), "本分钟同步失败次数")
}
