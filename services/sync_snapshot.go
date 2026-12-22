package services

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/go-mysql-org/go-mysql/mysql"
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

// A single repeatable-read transaction supplies every target. Never overlap result sets.
type readSnapshot struct {
	mu   sync.Mutex
	tx   *sql.Tx
	pos  mysql.Position
	gtid string
}

func (r *MySQLReader) dataSource() (querySource, func()) {
	if r.snapshot == nil {
		return r.db, func() {}
	}
	r.snapshot.mu.Lock()
	return r.snapshot.tx, r.snapshot.mu.Unlock
}
func sourcePosition(ctx context.Context, db *sql.DB) (mysql.Position, string, error) {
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
		return &readSnapshot{tx: tx, pos: before, gtid: g}, nil
	}
	return nil, fmt.Errorf("源库持续写入，未取得一致快照，请在低峰期重试")
}
func (r *MySQLReader) stream(ctx context.Context, db, table string, cols []string, size int, write func([][]any) error) error {
	conn, done := r.dataSource()
	defer done()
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
			if err := write(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(batch) > 0 {
		return write(batch)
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
	q, release := r.dataSource()
	defer release()
	return digest(ctx, q, db, table, cols)
}
