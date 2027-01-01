package services

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/go-mysql-org/go-mysql/mysql"
	"runtime"
	"strings"
	"sync"
	"time"
)

func ident(s string) string             { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
func qualified(db, table string) string { return ident(db) + "." + ident(table) }

type querySource interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Each checked-out transaction has exactly one active result set.
type readSnapshot struct {
	note string
	pool chan *sql.Tx
	all  []*sql.Tx
	pos  mysql.Position
	gtid string
}

func (r *MySQLReader) dataSource(ctx context.Context) (querySource, func(), error) {
	if r.snapshot == nil {
		return r.db, func() {}, nil
	}
	start := time.Now()
	select {
	case <-ctx.Done():
		r.perf.wait(start)
		return nil, nil, ctx.Err()
	case tx := <-r.snapshot.pool:
		r.perf.wait(start)
		return tx, func() { r.snapshot.pool <- tx }, nil
	}
}
func sourcePosition(ctx context.Context, db querySource) (mysql.Position, string, error) {
	rows, err := db.QueryContext(ctx, "SHOW BINARY LOG STATUS")
	if err != nil {
		rows, err = db.QueryContext(ctx, "SHOW MASTER STATUS")
	}
	if err != nil {
		return mysql.Position{}, "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil || len(cols) < 2 || !rows.Next() {
		return mysql.Position{}, "", fmt.Errorf("无法读取 Binlog 位点，请检查 log_bin 和复制权限")
	}
	var p mysql.Position
	var g sql.NullString
	args := make([]any, len(cols))
	for i := range args {
		args[i] = new(any)
	}
	args[0] = &p.Name
	args[1] = &p.Pos
	if len(cols) > 4 {
		args[4] = &g
	}
	err = rows.Scan(args...)
	return p, g.String, err
}

// Bracket the first InnoDB consistent read with two equal positions. Avoid locking the source globally.
func openSnapshot(ctx context.Context, db *sql.DB, mappings []DatabaseMapping, incremental bool) (*readSnapshot, error) {
	var first string
	for _, m := range mappings {
		if len(m.Tables) > 0 {
			first = qualified(m.SourceDB, m.Tables[0].SourceTable)
			break
		}
	}
	if first == "" {
		return nil, fmt.Errorf("未选择同步表")
	}
	for i := 0; i < 12; i++ {
		var before mysql.Position
		var g string
		var err error
		if incremental {
			before, g, err = sourcePosition(ctx, db)
			if err != nil {
				return nil, err
			}
		}
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return nil, err
		}
		var one int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+first+" LIMIT 1").Scan(&one)
		if err != nil && err != sql.ErrNoRows {
			tx.Rollback()
			return nil, err
		}
		if incremental {
			after, endGTID, err := sourcePosition(ctx, db)
			if err != nil {
				tx.Rollback()
				return nil, err
			}
			if before != after || g != endGTID {
				tx.Rollback()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(25 * time.Millisecond):
				}
				continue
			}
		}
		return newSnapshot([]*sql.Tx{tx}, before, g), nil
	}
	return nil, fmt.Errorf("源库持续写入，未取得一致快照，请在低峰期重试")
}

// Compare two order-independent aggregates. NULL and empty bytes are distinct.
// This is an accidental-corruption check, not a proof of equality.
type tableDigest struct {
	count int64
	sum   uint64
	xor   uint64
}

func rowChecksum(cols []string) string {
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = "COALESCE(HEX(CAST(" + ident(col) + " AS BINARY)), 'N')"
	}
	return "CRC32(CONCAT_WS(':'," + strings.Join(parts, ",") + "))"
}
func digest(ctx context.Context, q querySource, db, table string, cols []string, where string) (tableDigest, error) {
	var d tableDigest
	expr := rowChecksum(cols)
	err := q.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(h),0),BIT_XOR(h) FROM (SELECT "+expr+" AS h FROM "+qualified(db, table)+where+") AS hashes").Scan(&d.count, &d.sum, &d.xor)
	return d, err
}
func newSnapshot(txs []*sql.Tx, p mysql.Position, g string) *readSnapshot {
	s := &readSnapshot{all: txs, pool: make(chan *sql.Tx, len(txs)), pos: p, gtid: g}
	for _, tx := range txs {
		s.pool <- tx
	}
	return s
}
func (s *readSnapshot) close() {
	for _, tx := range s.all {
		tx.Rollback()
	}
}

// Bound the number of long-lived read views. A busy source, unavailable
// binlog status or a small connection pool keeps the single-view path.
func openFullSnapshot(ctx context.Context, db *sql.DB, m []DatabaseMapping, incr bool, workers int) (*readSnapshot, error) {
	if workers <= 0 {
		workers = min(8, max(2, runtime.NumCPU()))
	}
	n := 0
	first := ""
	for _, d := range m {
		n += len(d.Tables)
		if first == "" && len(d.Tables) > 0 {
			first = qualified(d.SourceDB, d.Tables[0].SourceTable)
		}
	}
	if n == 0 {
		return nil, fmt.Errorf("未选择同步表")
	}
	// A single large table can use multiple views for integer key ranges.
	n = min(workers, 32)
	if limit := db.Stats().MaxOpenConnections; limit > 0 {
		if limit == 1 && incr {
			return nil, fmt.Errorf("增量一致快照至少需要两个源库连接")
		}
		n = max(1, min(n, limit-1))
	}
	var reason string
	if n < min(workers, 32) {
		reason = fmt.Sprintf("源连接池限制，快照连接数调整到 %d", n)
	}
	for width := n; width > 1; width /= 2 {
		for attempt := 1; attempt <= 3; attempt++ {
			snap, err := alignedViews(ctx, db, first, width)
			if err == nil {
				snap.note = reason
				return snap, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			reason += fmt.Sprintf(" %d 路快照第 %d 次未对齐: %v", width, attempt, err)
			if !errors.Is(err, errSnapshotMoved) {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 20 * time.Millisecond):
			}
		}
	}
	snap, err := openSnapshot(ctx, db, m, incr)
	if snap != nil {
		snap.note = reason
	}
	return snap, err
}

var errSnapshotMoved = errors.New("创建读视图期间 Binlog 位点变化")

// Establish all InnoDB views inside one unchanged binlog interval.
// Pin the position queries to one connection and reject mixed server UUIDs.
func alignedViews(ctx context.Context, db *sql.DB, first string, n int) (out *readSnapshot, err error) {
	control, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer control.Close()
	var uuid string
	if err = control.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err != nil {
		return nil, err
	}
	if uuid == "" {
		return nil, fmt.Errorf("源实例 UUID 为空")
	}
	txs := make([]*sql.Tx, n)
	defer func() {
		if out == nil {
			for _, tx := range txs {
				if tx != nil {
					tx.Rollback()
				}
			}
		}
	}()
	var wg sync.WaitGroup
	parallel := func(f func(int) error) error {
		errs := make([]error, n)
		for i := range txs {
			wg.Add(1)
			go func(i int) { defer wg.Done(); errs[i] = f(i) }(i)
		}
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				return e
			}
		}
		return nil
	}
	if err = parallel(func(i int) error {
		tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if e != nil {
			return e
		}
		txs[i] = tx
		var id string
		if e = tx.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&id); e != nil {
			return e
		}
		if id != uuid {
			return fmt.Errorf("快照连接来自不同实例")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	p, g, e := sourcePosition(ctx, control)
	if e != nil {
		return nil, e
	}
	if p.Name == "" {
		return nil, fmt.Errorf("缺少 Binlog 文件名")
	}
	if err = parallel(func(i int) error {
		var one int
		e := txs[i].QueryRowContext(ctx, "SELECT 1 FROM "+first+" LIMIT 1").Scan(&one)
		if e == sql.ErrNoRows {
			return nil
		}
		return e
	}); err != nil {
		return nil, err
	}
	after, gtid, e := sourcePosition(ctx, control)
	if e != nil {
		return nil, e
	}
	if p != after || g != gtid {
		return nil, errSnapshotMoved
	}
	return newSnapshot(txs, p, g), nil
}
