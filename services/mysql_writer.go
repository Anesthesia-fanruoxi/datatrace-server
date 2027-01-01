package services

import (
	"context"
	"database/sql"
	"datatrace/common"
	"fmt"
	"strings"
)

// MySQLWriter 批量写入器
type MySQLWriter struct {
	loadData               bool
	directDrop             bool
	stages                 fullStages
	biDatabase, biSourceID string
	db                     *sql.DB
	tx                     *sql.Tx
	skip                   bool
	appendMode             bool
}

// NewMySQLWriter 创建写入器
func NewMySQLWriter(db *sql.DB) *MySQLWriter {
	return &MySQLWriter{db: db}
}

// DropTable 删除目标表
func (w *MySQLWriter) DropTable(ctx context.Context, database, table string) error {
	_, err := w.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", database, table))
	return err
}

// TruncateTable 清空目标表
func (w *MySQLWriter) TruncateTable(ctx context.Context, database, table string) error {
	_, err := w.db.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE `%s`.`%s`", database, table))
	return err
}

// CreateDatabase 创建目标数据库
func (w *MySQLWriter) CreateDatabase(ctx context.Context, database string) error {
	_, err := w.db.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", database))
	if err != nil {
		common.LogError("【CreateDatabase】❌ %s: %v", database, err)
	}
	return err
}

// BatchInsert 批量插入数据
func (w *MySQLWriter) BatchInsert(ctx context.Context, database, table string, columns []string, rows [][]interface{}) error {
	if len(rows) == 0 {
		return nil
	}

	if len(columns) == 0 {
		return fmt.Errorf("没有可写字段")
	}
	var runner interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	} = w.db
	if w.tx != nil {
		runner = w.tx
	}
	cols := make([]string, len(columns))
	for i, c := range columns {
		cols[i] = ident(c)
	}

	// 单行占位符
	placeholders := "(" + strings.Repeat("?,", len(columns)-1) + "?)"

	// 分批拼接多值 INSERT
	// 占位符上限 65535，同时单条 SQL 不超过 ~10000 行避免超大包
	maxRowsPerStmt := 65535 / len(columns)
	if maxRowsPerStmt > 10000 {
		maxRowsPerStmt = 10000
	}
	if maxRowsPerStmt < 1 {
		maxRowsPerStmt = 1
	}

	for start := 0; start < len(rows); start += maxRowsPerStmt {
		end := start + maxRowsPerStmt
		if end > len(rows) {
			end = len(rows)
		}
		batch := rows[start:end]

		allValues := make([]any, 0, len(batch)*len(columns))
		allPlaceholders := make([]string, 0, len(batch))
		for _, row := range batch {
			allPlaceholders = append(allPlaceholders, placeholders)
			for _, v := range row {
				allValues = append(allValues, v)
			}
		}

		query := fmt.Sprintf("INSERT INTO `%s`.`%s` (%s) VALUES %s",
			database, table,
			strings.Join(cols, ","),
			strings.Join(allPlaceholders, ","))

		res, err := runner.ExecContext(ctx, query, allValues...)
		if err != nil {
			return fmt.Errorf("批量插入失败 (offset=%d): %w", start, err)
		}
		if affected, err := res.RowsAffected(); err != nil || affected != int64(len(batch)) {
			return fmt.Errorf("批次写入行数不匹配，期望 %d，实际 %d", len(batch), affected)
		}
	}
	return nil
}

// ExecDDL 执行任意 DDL
func (w *MySQLWriter) ExecDDL(ctx context.Context, ddl string) error {
	_, err := w.db.ExecContext(ctx, ddl)
	return err
}

// TableExists 检查表是否存在
func (w *MySQLWriter) TableExists(ctx context.Context, database, table string) (bool, error) {
	query := "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?"
	var count int
	err := w.db.QueryRowContext(ctx, query, database, table).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// insertBatch belongs to one table worker and one transaction. database/sql
// closes prepared statements at commit or rollback. Keep only the common
// batch shape and reuse the argument storage for partial batches as well.
type insertBatch struct {
	stmt *sql.Stmt
	args []any
}

func (b *insertBatch) exec(ctx context.Context, tx *sql.Tx, database, table string, columns []string, rows [][]any, size int) error {
	if len(rows) == 0 {
		return nil
	}
	if len(columns) == 0 || len(rows) > size || size > min(10000, 65535/len(columns)) {
		return fmt.Errorf("无效的全量写入批次")
	}
	n := len(columns) * len(rows)
	if cap(b.args) < n {
		b.args = make([]any, n)
	}
	args := b.args[:n]
	defer clear(args)
	for i, row := range rows {
		if len(row) != len(columns) {
			return fmt.Errorf("第 %d 行列数不匹配", i+1)
		}
		copy(args[i*len(columns):], row)
	}
	var res sql.Result
	var err error
	if b.stmt == nil || len(rows) != size {
		tuple := "(" + strings.Repeat("?,", len(columns)-1) + "?)"
		query := "INSERT INTO " + qualified(database, table) + " (" + quoteColumns(columns) + ") VALUES " + strings.Repeat(tuple+",", len(rows)-1) + tuple
		if len(rows) == size {
			b.stmt, err = tx.PrepareContext(ctx, query)
			if err != nil {
				return fmt.Errorf("预编译批量写入失败: %w", err)
			}
		} else {
			res, err = tx.ExecContext(ctx, query, args...)
		}
	}
	if len(rows) == size {
		res, err = b.stmt.ExecContext(ctx, args...)
	}
	if err != nil {
		return fmt.Errorf("批量插入失败: %w", err)
	}
	if count, err := res.RowsAffected(); err != nil || count != int64(len(rows)) {
		return fmt.Errorf("批次写入行数不匹配，期望 %d，实际 %d", len(rows), count)
	}
	return nil
}
