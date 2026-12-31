package services

import (
	"context"
	"database/sql"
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
			after, _, err := sourcePosition(ctx, db)
			if err != nil {
				tx.Rollback()
				return nil, err
			}
			if before != after {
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
func (r *MySQLReader) stream(ctx context.Context, db, table string, cols []string, size int, write func([][]any) error) error {
	conn, done, err := r.dataSource(ctx)
	if err != nil {
		return err
	}
	defer done()
	start := time.Now()
	defer func() { r.perf.update(func(d *SyncPerformance) { d.ReadMS += ms(start); d.Reads++ }) }()
	flush := func(rows [][]any) error {
		r.perf.update(func(d *SyncPerformance) { d.ReadMS += ms(start) })
		r.perf.batch(rows, true)
		err := write(rows)
		start = time.Now()
		return err
	}
	rows, err := conn.QueryContext(ctx, "SELECT "+quoteColumns(cols)+" FROM "+qualified(db, table))
	if err != nil {
		return err
	}
	defer rows.Close()
	batch := make([][]any, 0, size)
	for rows.Next() {
		row := make([]any, len(cols))
		args := make([]any, len(cols))
		for i := range args {
			args[i] = &row[i]
		}
		if err := rows.Scan(args...); err != nil {
			return err
		}
		batch = append(batch, row)
		if len(batch) == size {
			if err := flush(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(batch) > 0 {
		return flush(batch)
	}
	return nil
}

// Compare two order-independent aggregates. NULL and empty bytes are distinct.
// This is an accidental-corruption check, not a proof of equality.
type tableDigest struct {
	sum uint64
	xor uint64
}

func digest(ctx context.Context, q querySource, db, table string, cols []string) (tableDigest, error) {
	var d tableDigest
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = "COALESCE(HEX(CAST(" + ident(col) + " AS BINARY)), 'N')"
	}
	expr := "CRC32(CONCAT_WS(':'," + strings.Join(parts, ",") + "))"
	err := q.QueryRowContext(ctx, "SELECT COALESCE(SUM(h),0),BIT_XOR(h) FROM (SELECT "+expr+" AS h FROM "+qualified(db, table)+") AS hashes").Scan(&d.sum, &d.xor)
	return d, err
}
func (r *MySQLReader) digest(ctx context.Context, db, table string, cols []string) (tableDigest, error) {
	q, release, err := r.dataSource(ctx)
	if err != nil {
		return tableDigest{}, err
	}
	defer release()
	defer r.perf.verify(time.Now())
	return digest(ctx, q, db, table, cols)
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
	n = min(n, workers, 4)
	if limit := db.Stats().MaxOpenConnections; limit > 0 {
		n = min(n, limit-1)
	}
	if n > 1 {
		if s := alignedViews(ctx, db, first, n); s != nil {
			return s, nil
		}
	}
	return openSnapshot(ctx, db, m, incr)
}

// Establish all InnoDB views inside one unchanged binlog interval.
// Pin the position queries to one connection and reject mixed server UUIDs.
func alignedViews(ctx context.Context, db *sql.DB, first string, n int) (out *readSnapshot) {
	control, err := db.Conn(ctx)
	if err != nil {
		return nil
	}
	defer control.Close()
	var uuid string
	if control.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid) != nil || uuid == "" {
		return nil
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
	parallel := func(f func(int) error) bool {
		errs := make([]error, n)
		for i := range txs {
			wg.Add(1)
			go func(i int) { defer wg.Done(); errs[i] = f(i) }(i)
		}
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				return false
			}
		}
		return true
	}
	if !parallel(func(i int) error {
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
	}) {
		return nil
	}
	p, g, e := sourcePosition(ctx, control)
	if e != nil || p.Name == "" {
		return nil
	}
	if !parallel(func(i int) error {
		var one int
		e := txs[i].QueryRowContext(ctx, "SELECT 1 FROM "+first+" LIMIT 1").Scan(&one)
		if e == sql.ErrNoRows {
			return nil
		}
		return e
	}) {
		return nil
	}
	after, gtid, e := sourcePosition(ctx, control)
	if e != nil || p != after || g != gtid {
		return nil
	}
	return newSnapshot(txs, p, g)
}
