package services

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"datatrace/models"
	"encoding/json"
	"errors"
	"fmt"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"math/big"
	"slices"
	"strings"
	"time"
)

type CheckRequest struct {
	TaskID          string `json:"task_id" gorm:"size:36"`
	TargetID        string `json:"target_id" gorm:"size:36"`
	SourceDB        string `json:"source_db" gorm:"size:64"`
	SourceTable     string `json:"source_table" gorm:"size:64"`
	Mode            string `json:"mode" gorm:"size:16"`
	FromID          string `json:"from_id" gorm:"size:24"`
	ToID            string `json:"to_id" gorm:"size:24"`
	IntervalMinutes int    `json:"interval_minutes"`
}
type biCheck struct {
	checkpointDB, checkpointID string
	ID                         uint `json:"id"`
	CheckRequest               `gorm:"embedded"`
	SourceID                   string `json:"source_id" gorm:"size:36"`
	TargetDB                   string `json:"target_db" gorm:"size:64"`
	TargetTable                string `json:"target_table" gorm:"size:64"`
	Time                       int64  `json:"time"`
	Next                       int64  `json:"next"`
	Status                     string `json:"status" gorm:"size:32"`
	Message                    string `json:"message"`
	SourceRows                 int64  `json:"source_rows"`
	TargetRows                 int64  `json:"target_rows"`
	Differences                int64  `json:"differences"`
}
type biDiff struct {
	ID        uint   `json:"id"`
	CheckID   uint   `json:"check_id" gorm:"index"`
	PK        string `json:"pk" gorm:"size:24"`
	Kind      string `json:"kind"`
	BeforeSrc string `json:"-"`
	BeforeDst string `json:"-"`
	Fields    string `json:"fields"`
	Fixed     bool   `json:"fixed"`
}
type biRepair struct {
	ID           uint   `json:"id"`
	DiffID       uint   `json:"diff_id"`
	TaskID       string `json:"task_id"`
	TableNameStr string `json:"table"`
	PK           string `json:"pk"`
	Time         int64  `json:"time"`
	Action       string `json:"action"`
	Status       string `json:"status"`
}

func (b *BI) CheckList(ctx context.Context, kind string, id uint) (any, error) {
	q := b.db.WithContext(ctx).Order("id desc").Limit(200)
	switch kind {
	case "differences":
		var d []biDiff
		err := q.Where("check_id=?", id).Limit(500).Find(&d).Error
		return d, err
	case "repairs":
		var r []biRepair
		err := q.Find(&r).Error
		return r, err
	}
	var c []biCheck
	err := q.Find(&c).Error
	return c, err
}
func (b *BI) resolve(c *biCheck) ([]string, error) {
	var task models.SyncTask
	if err := b.db.First(&task, "id=?", c.TaskID).Error; err != nil {
		return nil, err
	}
	return resolveBIMapping(c, &task)
}
func resolveBIMapping(c *biCheck, task *models.SyncTask) ([]string, error) {
	var cfg TaskConfig
	if err := json.Unmarshal([]byte(task.Config), &cfg); err != nil {
		return nil, err
	}
	ids := cfg.GetTargetIDs()
	if len(ids) == 0 {
		ids = []string{task.TargetID}
	}
	if slices.Contains(ids, c.TargetID) && task.SourceID != c.TargetID {
		mappings := cfg.GetEffectiveMappings(c.TargetID)
		for _, d := range mappings {
			for _, t := range d.Tables {
				if d.SourceDB == c.SourceDB && t.SourceTable == c.SourceTable && !strings.HasPrefix(strings.ToLower(t.TargetTable), "_datatrace_") {
					if c.SourceID != "" && (c.SourceID != task.SourceID || c.TargetDB != d.TargetDB || c.TargetTable != t.TargetTable) {
						return nil, fmt.Errorf("映射已变更")
					}
					c.SourceID, c.TargetDB, c.TargetTable = task.SourceID, d.TargetDB, t.TargetTable
					c.checkpointDB, c.checkpointID = "", ""
					if task.FullSyncCompleted && task.CheckpointPlan != "" && cfg.SyncConfig.BinlogPositionMode == "gtid" {
						c.checkpointDB, c.checkpointID = mappings[0].TargetDB, c.TargetID
						if task.CheckpointGroups != "" {
							var groups []checkpointGroup
							if err := json.Unmarshal([]byte(task.CheckpointGroups), &groups); err != nil {
								return nil, err
							}
							for _, g := range groups {
								if g.Target == c.TargetID && slices.Contains(g.Tables, TableKey(c.SourceDB, c.SourceTable)) {
									c.checkpointDB, c.checkpointID = g.Database, g.Key
									break
								}
							}
						}
					}
					return t.Columns, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("请选择有效的跨数据源任务映射")
}
func validateCheck(r CheckRequest) error {
	if r.Mode != "content" && r.Mode != "count" || r.IntervalMinutes < 0 || r.IntervalMinutes > 525600 {
		return fmt.Errorf("校验方式或周期无效")
	}
	var lo *big.Int
	for _, v := range []string{r.FromID, r.ToID} {
		if v == "" {
			continue
		}
		n, ok := new(big.Int).SetString(v, 10)
		if !ok || n.String() != v || (!n.IsInt64() && !n.IsUint64()) || lo != nil && n.Cmp(lo) < 0 {
			return fmt.Errorf("请输入有效的整数主键范围")
		}
		lo = n
	}
	return nil
}
func (b *BI) StartCheck(r CheckRequest) (any, error) {
	if err := validateCheck(r); err != nil {
		return nil, err
	}
	c := biCheck{CheckRequest: r, Time: time.Now().UnixMilli(), Status: "running"}
	if _, err := b.resolve(&c); err != nil {
		return nil, err
	}
	if !b.checkMu.TryLock() {
		return nil, fmt.Errorf("已有校验或修复正在执行")
	}
	if b.ctx.Err() != nil {
		b.checkMu.Unlock()
		return nil, b.ctx.Err()
	}
	if r.IntervalMinutes > 0 {
		c.Next = c.Time + int64(r.IntervalMinutes)*60000
	}
	if err := b.db.Create(&c).Error; err != nil {
		b.checkMu.Unlock()
		return nil, err
	}
	b.wg.Add(1)
	go func(job biCheck) {
		defer b.wg.Done()
		defer b.checkMu.Unlock()
		err := b.check(&job)
		job.Status = "consistent"
		if err != nil {
			job.Status = "failed"
			job.Message = err.Error()
		} else if job.Differences > 0 {
			job.Status = "different"
			b.alert(job.TaskID, "difference", float64(job.Differences), job.SourceDB+"."+job.SourceTable+" 校验差异")
		}
		b.db.Model(&job).Select("status", "message", "source_rows", "target_rows", "differences").Updates(&job)
	}(c)
	return c, nil
}
func (b *BI) StopSchedule(id uint) error {
	return b.db.Model(&biCheck{}).Where("id=?", id).Updates(map[string]any{"interval_minutes": 0, "next": 0}).Error
}
func (b *BI) schedule() {
	var jobs []biCheck
	now := time.Now().UnixMilli()
	b.db.Where("interval_minutes>0 AND next<=? AND status <> 'running'", now).Order("next").Find(&jobs)
	for _, c := range jobs {
		r := c.CheckRequest
		r.IntervalMinutes = 0
		if _, err := b.StartCheck(r); err == nil {
			b.db.Model(&c).Where("interval_minutes>0").Update("next", now+int64(c.IntervalMinutes)*60000)
			return
		}
	}
}

type biReader struct {
	db   *sql.DB
	name string
	cols []string
	pk   string
}

func (b *BI) reader(ctx context.Context, id, db, tbl string, cols []string, needsPK bool) (*biReader, error) {
	dsn, err := b.ctl.buildDSN(id)
	if err != nil {
		return nil, err
	}
	dbConn, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	r := &biReader{db: dbConn, name: qualified(db, tbl)}
	defer func() {
		if r.cols == nil {
			dbConn.Close()
		}
	}()
	reader := NewMySQLReader(dbConn)
	fields, err := reader.GetColumns(ctx, db, tbl)
	if err != nil {
		return nil, err
	}
	keys, err := reader.GetPrimaryKeys(ctx, db, tbl)
	if err != nil {
		return nil, err
	}
	names := []string{}
	for _, f := range fields {
		names = append(names, f.Name)
		if len(keys) == 1 && f.Name == keys[0] && slices.Contains([]string{"int", "bigint", "smallint", "mediumint", "tinyint"}, strings.FieldsFunc(strings.ToLower(f.Type), func(r rune) bool { return r == ' ' || r == '(' })[0]) {
			r.pk = f.Name
		}
	}
	if needsPK && r.pk == "" {
		return nil, fmt.Errorf("分块校验需要单列整数主键，可使用整表行数校验")
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("表不存在")
	}
	if len(cols) == 0 {
		cols = names
	}
	for _, col := range cols {
		if !slices.Contains(names, col) {
			return nil, fmt.Errorf("列 %s 缺失", col)
		}
	}
	if needsPK && !slices.Contains(cols, r.pk) {
		return nil, fmt.Errorf("映射未包含主键")
	}
	r.cols = cols
	return r, nil
}
func (b *BI) readers(ctx context.Context, c *biCheck) (*biReader, *biReader, error) {
	cols, err := b.resolve(c)
	if err != nil {
		return nil, nil, err
	}
	pk := c.Mode == "content" || c.FromID != "" || c.ToID != ""
	src, err := b.reader(ctx, c.SourceID, c.SourceDB, c.SourceTable, cols, pk)
	if err != nil {
		return nil, nil, err
	}
	dst, err := b.reader(ctx, c.TargetID, c.TargetDB, c.TargetTable, src.cols, pk)
	if err != nil {
		src.db.Close()
		return nil, nil, err
	}
	if pk && dst.pk != src.pk {
		src.db.Close()
		dst.db.Close()
		return nil, nil, fmt.Errorf("源端与目标主键不一致")
	}
	return src, dst, nil
}
func (r *biReader) columns() string {
	var names []string
	for _, c := range r.cols {
		names = append(names, ident(c))
	}
	return strings.Join(names, ",")
}
func (r *biReader) bounds(c *biCheck, last string) (string, []any) {
	q := " WHERE 1=1"
	args := []any{}
	if last != "" {
		q += " AND " + ident(r.pk) + ">?"
		args = append(args, last)
	} else if c.FromID != "" {
		q += " AND " + ident(r.pk) + ">=?"
		args = append(args, c.FromID)
	}
	if c.ToID != "" {
		q += " AND " + ident(r.pk) + "<=?"
		args = append(args, c.ToID)
	}
	return q, args
}

type biRow []any

func (row biRow) digest() string {
	raw, _ := json.Marshal(row)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}
func (r *biReader) scan(scanner interface{ Scan(...any) error }) (biRow, error) {
	v := make(biRow, len(r.cols))
	args := make([]any, len(v))
	for i := range v {
		args[i] = &v[i]
	}
	if err := scanner.Scan(args...); err != nil {
		return nil, err
	}
	return v, nil
}

type biCursor struct {
	*biReader
	tx    *sql.Tx
	last  string
	batch []biRow
	end   bool
	count *int64
}

func (cur *biCursor) peek(ctx context.Context, c *biCheck) (biRow, string, error) {
	if len(cur.batch) == 0 && !cur.end {
		q, args := cur.bounds(c, cur.last)
		rows, err := cur.tx.QueryContext(ctx, "SELECT "+cur.columns()+" FROM "+cur.name+q+" ORDER BY "+ident(cur.pk)+" LIMIT 1000", args...)
		if err != nil {
			return nil, "", err
		}
		defer rows.Close()
		for rows.Next() {
			row, e := cur.scan(rows)
			if e != nil {
				return nil, "", e
			}
			cur.batch = append(cur.batch, row)
		}
		if err = rows.Err(); err != nil {
			return nil, "", err
		}
		cur.end = len(cur.batch) < 1000
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if len(cur.batch) == 0 {
		return nil, "", nil
	}
	row := cur.batch[0]
	v := row[slices.Index(cur.cols, cur.pk)]
	key := fmt.Sprint(v)
	if raw, ok := v.([]byte); ok {
		key = string(raw)
	}
	if _, ok := new(big.Int).SetString(key, 10); !ok {
		return nil, "", fmt.Errorf("非整数主键")
	}
	return row, key, nil
}
func (cur *biCursor) pop(key string) { cur.last = key; cur.batch = cur.batch[1:]; *cur.count++ }
func (b *BI) check(c *biCheck) error {
	ctx, cancel := context.WithTimeout(b.ctx, 6*time.Hour)
	defer cancel()
	src, dst, err := b.readers(ctx, c)
	if err != nil {
		return err
	}
	defer src.db.Close()
	defer dst.db.Close()
	a, d := biCursor{biReader: src, count: &c.SourceRows}, biCursor{biReader: dst, count: &c.TargetRows}
	if err := openBISnapshots(ctx, c, &a, &d); err != nil {
		return err
	}
	defer a.tx.Rollback()
	defer d.tx.Rollback()
	if c.Mode == "count" {
		for _, cur := range []*biCursor{&a, &d} {
			q, args := cur.bounds(c, "")
			if err = cur.tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+cur.name+q, args...).Scan(cur.count); err != nil {
				return err
			}
		}
		c.Differences = max(c.SourceRows, c.TargetRows) - min(c.SourceRows, c.TargetRows)
		return nil
	}
	diffs := []biDiff{}
	for {
		x, k, err := a.peek(ctx, c)
		if err != nil {
			return err
		}
		y, l, err := d.peek(ctx, c)
		if err != nil {
			return err
		}
		if x == nil && y == nil {
			break
		}
		diff := biDiff{CheckID: c.ID, PK: k}
		i, _ := new(big.Int).SetString(k, 10)
		j, _ := new(big.Int).SetString(l, 10)
		switch {
		case y == nil || x != nil && i.Cmp(j) < 0:
			diff.Kind = "missing"
			y = nil
			a.pop(k)
		case x == nil || i.Cmp(j) > 0:
			diff.Kind = "extra"
			diff.PK = l
			x = nil
			d.pop(l)
		default:
			a.pop(k)
			d.pop(l)
			if x.digest() == y.digest() {
				continue
			}
			diff.Kind = "changed"
			var fields []string
			for idx := range x {
				if (biRow{x[idx]}).digest() != (biRow{y[idx]}).digest() {
					fields = append(fields, src.cols[idx])
				}
			}
			diff.Fields = strings.Join(fields, ",")
		}
		c.Differences++
		if len(diffs) < 500 {
			diff.BeforeSrc = x.digest()
			diff.BeforeDst = y.digest()
			diffs = append(diffs, diff)
		}
	}
	if len(diffs) > 0 {
		return b.db.CreateInBatches(diffs, 100).Error
	}
	return nil
}
func (r *biReader) one(ctx context.Context, tx *sql.Tx, pk string, lock string) (biRow, error) {
	v, err := r.scan(tx.QueryRowContext(ctx, "SELECT "+r.columns()+" FROM "+r.name+" WHERE "+ident(r.pk)+"=? "+lock, pk))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return v, err
}
func (b *BI) Repair(ctx context.Context, id uint, confirm string) (any, error) {
	if !b.checkMu.TryLock() {
		return nil, fmt.Errorf("校验或修复执行中")
	}
	defer b.checkMu.Unlock()
	var diff biDiff
	var c biCheck
	if id == 0 || b.db.First(&diff, id).Error != nil || diff.Fixed || b.db.First(&c, diff.CheckID).Error != nil || c.Status != "different" || confirm != c.TargetDB+"."+c.TargetTable+"/"+diff.PK {
		return nil, fmt.Errorf("差异已处理或确认信息不匹配")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	src, dst, err := b.readers(ctx, &c)
	if err != nil {
		return nil, err
	}
	defer src.db.Close()
	defer dst.db.Close()
	rec := biRepair{DiffID: id, TaskID: c.TaskID, TableNameStr: c.TargetDB + "." + c.TargetTable, PK: diff.PK, Action: diff.Kind, Time: time.Now().UnixMilli(), Status: "pending"}
	if err = b.db.Create(&rec).Error; err != nil {
		return nil, err
	}
	err = b.db.WithContext(ctx).Transaction(func(meta *gorm.DB) error {
		var t models.SyncTask
		if e := meta.Clauses(clause.Locking{Strength: "UPDATE"}).First(&t, "id=?", c.TaskID).Error; e != nil {
			return e
		}
		if t.IsRunning || b.ctl.execMgr.IsRunning(c.TaskID) {
			return fmt.Errorf("请先停止任务，避免与正在同步的事务冲突")
		}
		cols, e := resolveBIMapping(&c, &t)
		if e != nil {
			return e
		}
		if len(cols) > 0 && !slices.Equal(cols, src.cols) {
			return fmt.Errorf("映射列已变更，请重新校验")
		}
		if c.checkpointDB != "" {
			var aligned bool
			var executed string
			if e := src.db.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&executed); e != nil {
				return e
			}
			if e := dst.db.QueryRowContext(ctx, "SELECT GTID_SUBSET(?,gtid) FROM "+qualified(c.checkpointDB, checkpointTable)+" WHERE task_id=? AND target_id=?", executed, c.TaskID, c.checkpointID).Scan(&aligned); e != nil || !aligned {
				return fmt.Errorf("源端位点尚未追平，请恢复同步后重新校验")
			}
		}
		for _, r := range []*biReader{src, dst} {
			var engine string
			db, table := c.SourceDB, c.SourceTable
			if r == dst {
				db, table = c.TargetDB, c.TargetTable
			}
			if e := r.db.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", db, table).Scan(&engine); e != nil || engine != "InnoDB" {
				return fmt.Errorf("仅支持 InnoDB 事务修复")
			}
		}
		a, e := src.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if e != nil {
			return e
		}
		defer a.Rollback()
		d, e := dst.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if e != nil {
			return e
		}
		defer d.Rollback()
		x, e := src.one(ctx, a, diff.PK, "FOR SHARE")
		if e != nil {
			return e
		}
		y, e := dst.one(ctx, d, diff.PK, "FOR UPDATE")
		if e != nil {
			return e
		}
		if x.digest() != diff.BeforeSrc || y.digest() != diff.BeforeDst {
			return fmt.Errorf("记录已变化，需重新校验")
		}
		where := " WHERE " + ident(dst.pk) + "=?"
		switch diff.Kind {
		case "extra":
			_, e = d.ExecContext(ctx, "DELETE FROM "+dst.name+where, diff.PK)
		case "missing":
			_, e = d.ExecContext(ctx, "INSERT INTO "+dst.name+" ("+dst.columns()+") VALUES ("+strings.TrimSuffix(strings.Repeat("?,", len(x)), ",")+")", x...)
		case "changed":
			var sets []string
			for _, col := range dst.cols {
				sets = append(sets, ident(col)+"=?")
			}
			_, e = d.ExecContext(ctx, "UPDATE "+dst.name+" SET "+strings.Join(sets, ",")+where, append(x, diff.PK)...)
		}
		if e != nil {
			return e
		}
		v, e := dst.one(ctx, d, diff.PK, "")
		if e != nil || v.digest() != x.digest() {
			return fmt.Errorf("复检失败，已回滚")
		}
		if e = d.Commit(); e != nil {
			return e
		}
		return meta.Model(&diff).Update("fixed", true).Error
	})
	rec.Status = "verified"
	if err != nil {
		rec.Status = "failed"
	}
	if e := b.db.Save(&rec).Error; e != nil {
		return nil, e
	}
	return rec, err
}

// Establish the source read view between two GTID samples. The target checkpoint
// and table reads share a read view, so an exact match survives later writes.
func openBISnapshots(ctx context.Context, c *biCheck, a, d *biCursor) error {
	opts := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	c.Message = "独立快照，未确认相同位点"
	for attempt := 0; attempt < 4; attempt++ {
		var err error
		if a.tx, err = a.db.BeginTx(ctx, opts); err != nil {
			return err
		}
		var before, after string
		if c.checkpointDB != "" {
			_ = a.tx.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&before)
		}
		q, args := a.bounds(c, "")
		var one int
		if err = a.tx.QueryRowContext(ctx, "SELECT 1 FROM "+a.name+q+" LIMIT 1", args...).Scan(&one); err != nil && !errors.Is(err, sql.ErrNoRows) {
			a.tx.Rollback()
			return err
		}
		if before != "" {
			_ = a.tx.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&after)
		}
		if d.tx, err = d.db.BeginTx(ctx, opts); err != nil {
			a.tx.Rollback()
			return err
		}
		if before == "" {
			return nil
		}
		var match bool
		err = d.tx.QueryRowContext(ctx, "SELECT GTID_SUBSET(?,gtid) AND GTID_SUBSET(gtid,?) FROM "+qualified(c.checkpointDB, checkpointTable)+" WHERE task_id=? AND target_id=?", before, before, c.TaskID, c.checkpointID).Scan(&match)
		if err != nil {
			return nil
		}
		if before == after && match {
			c.Message = "GTID 位点一致"
			return nil
		}
		if attempt == 3 {
			return nil
		}
		a.tx.Rollback()
		d.tx.Rollback()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}
	return nil
}
