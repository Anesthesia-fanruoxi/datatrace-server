package services

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	"time"
)

// Each target owns a synchronous listener. Backpressure reaches the binlog reader;
// no in-memory queue can acknowledge an uncommitted event.
type BinlogListener struct {
	applyStart time.Time
	canal.DummyEventHandler
	ctx      context.Context
	sink     *replicaTarget
	tx       *sql.Tx
	ops      transactionOps
	rows     int64
	bytes    int64
	skip     error
	changed  bool
	ddlTable string
	ddl      bool
	xid      bool
	last     time.Time
}

func valueBytes(v any) int64 {
	switch x := v.(type) {
	case []byte:
		return int64(len(x))
	case string:
		return int64(len(x))
	case nil:
		return 0
	default:
		return 8
	}
}

// rowBytes 估算 Binlog 事件携带的行数据逻辑大小（近似列值载荷，不含协议开销）。
func rowBytes(m map[string]any) int64 {
	var n int64
	for _, v := range m {
		n += valueBytes(v)
	}
	return n
}

func (l *BinlogListener) rollback() {
	if l.tx != nil {
		l.tx.Rollback()
		l.tx = nil
	}
}
func (l *BinlogListener) OnTableNotFound(_ *replication.EventHeader, e *replication.RowsEvent) error {
	if _, ok := l.sink.mapper.routes[TableKey(string(e.Table.Schema), string(e.Table.Table))]; ok {
		return fmt.Errorf("无法获取同步表结构")
	}
	return nil
}
func decodeRows(e *canal.RowsEvent, r route, apply func(*BinlogEvent) error) error {
	stride := 1
	switch e.Action {
	case canal.UpdateAction:
		stride = 2
	case canal.DeleteAction, canal.InsertAction:
	default:
		return fmt.Errorf("不支持的行事件 %s", e.Action)
	}
	if len(e.Rows)%stride != 0 {
		return fmt.Errorf("更新前后行不成对")
	}
	var keys []string
	for _, idx := range e.Table.PKColumns {
		keys = append(keys, e.Table.Columns[idx].Name)
	}
	keys = projectedKeys(keys, r.fields)
	for i := 0; i < len(e.Rows); i += stride {
		for _, row := range e.Rows[i : i+stride] {
			if len(row) != len(e.Table.Columns) {
				return fmt.Errorf("Binlog 列数与表结构不一致")
			}
		}
		data, err := r.project(rowToMap(e.Table, e.Rows[i+stride-1]))
		if err != nil {
			return err
		}
		ev := &BinlogEvent{Type: e.Action, Database: e.Table.Schema, Table: e.Table.Name, Keys: keys, Data: data}
		if stride == 2 {
			ev.OldData, err = r.project(rowToMap(e.Table, e.Rows[i]))
			if err != nil {
				return err
			}
		}
		if err := apply(ev); err != nil {
			return err
		}
	}
	return nil
}
func (l *BinlogListener) OnRow(e *canal.RowsEvent) error {
	s := l.sink
	r, ok := s.mapper.routes[TableKey(e.Table.Schema, e.Table.Name)]
	if !ok {
		return nil
	}
	if err := l.ctx.Err(); err != nil {
		return err
	}
	if l.applyStart.IsZero() {
		l.applyStart = s.pipe.begin(apply)
	}
	if l.tx == nil && l.skip == nil {
		tx, err := s.db.BeginTx(l.ctx, nil)
		if err != nil {
			return err
		}
		l.tx = tx
	}
	handle := func(err error) error {
		if err == nil {
			return nil
		}
		if !s.allowSkip(err) {
			return fmt.Errorf("%s.%s: %w", r.db, r.table, err)
		}
		l.rollback()
		l.skip = err
		return nil
	}
	// One bounded batch per binlog row event, never across statements or XIDs.
	var names []string
	var batch [][]any
	decodeStart := time.Now()
	var sqlTime time.Duration
	before := l.rows
	err := decodeRows(e, r, func(ev *BinlogEvent) error {
		l.rows++
		if l.ops == nil {
			l.ops = make(transactionOps)
		}
		l.ops.record(r, ev.Type)
		l.ops.payload(r, ev)
		s.run.svc.metrics.analytics().read(s.task, s.id, 1)
		l.bytes += rowBytes(ev.Data)
		if l.skip != nil {
			return nil
		}
		if e.Action == canal.InsertAction && len(e.Rows) > 1 {
			if names == nil {
				names = sortedNames(ev.Data)
			}
			row := make([]any, len(names))
			for i, k := range names {
				row[i] = ev.Data[k]
			}
			batch = append(batch, row)
			return nil
		}
		h := EventSQLHandler{l.tx, l.ctx}
		start := time.Now()
		err := handle(h.ApplyEvent(ev, r.db, r.table))
		sqlTime += time.Since(start)
		return err
	})
	s.pipe.end(capture, decodeStart.Add(sqlTime), l.rows-before, 1, err)
	if err != nil {
		return err
	}
	if len(batch) > 0 {
		w := MySQLWriter{tx: l.tx}
		return handle(w.BatchInsert(l.ctx, r.db, r.table, names, batch))
	}
	return nil
}
func (l *BinlogListener) OnXID(_ *replication.EventHeader, _ mysql.Position) error {
	l.xid = true
	return nil
}
func (l *BinlogListener) OnPosSynced(header *replication.EventHeader, p mysql.Position, set mysql.GTIDSet, force bool) error {
	if header == nil {
		return nil
	}
	if !l.xid && !l.ddl {
		if l.tx == nil && l.rows == 0 {
			l.sink.observe(p)
		}
		return nil
	}
	l.xid = false
	if l.rows == 0 && !l.ddl {
		l.sink.observe(p)
	}
	if l.rows == 0 && !l.ddl && time.Since(l.last) < time.Minute {
		return nil
	}
	if l.rows == 0 && !l.ddl && l.sink.sameServer {
		return nil
	}
	g := ""
	if l.sink.useGTID {
		if set == nil {
			return fmt.Errorf("缺少事务 GTID")
		}
		g = set.String()
	}
	if l.tx == nil {
		tx, err := l.sink.db.BeginTx(l.ctx, nil)
		if err != nil {
			return err
		}
		l.tx = tx
	}
	if err := l.sink.save(l.ctx, l.tx, p, g); err != nil {
		return err
	}
	if err := l.sink.stageBI(l.ctx, l.tx, l.ops, l.skip, l.ddlTable, 1); err != nil {
		return err
	}
	start := time.Now()
	commitStart := l.sink.pipe.begin(commit)
	err := l.tx.Commit()
	l.sink.pipe.end(commit, commitStart, 0, 0, err)
	if err != nil {
		return err
	}
	if !l.applyStart.IsZero() {
		l.sink.pipe.end(apply, l.applyStart, l.rows, 0, l.skip)
		l.applyStart = time.Time{}
	}
	l.tx = nil
	l.last = time.Now()
	l.sink.observe(p)
	l.sink.report(l.ctx, p, l.rows, l.bytes, l.skip)
	l.sink.measure(l.ops, l.skip, start, header.Timestamp, 1)
	l.ddlTable = ""
	l.ops.finish(l.sink.run.svc.metrics, l.skip)
	l.ops = nil
	l.rows = 0
	l.bytes = 0
	l.skip = nil
	l.ddl = false
	return nil
}

// rowToMap 将 canal 行数据转为 map
func rowToMap(table *schema.Table, row []interface{}) map[string]interface{} {
	m := make(map[string]interface{})
	for i, col := range table.Columns {
		if i < len(row) {
			m[col.Name] = row[i]
		}
	}
	return m
}
