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
	db         *sql.DB
	tx         *sql.Tx
	skip       bool
	appendMode bool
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
