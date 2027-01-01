package services

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/google/uuid"
	"log"
	"strings"
	"time"
)

// One plan per target. Only tables created by this run are eligible for cleanup.
type fullStages map[string]*fullStage
type fullStage struct {
	db, name, private string
	exists            bool
}

func privateID() string { return strings.ReplaceAll(uuid.NewString(), "-", "") }
func (m fullStages) cleanup(dsn string) {
	if len(m) == 0 {
		return
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Print(err)
		return
	}
	defer db.Close()
	for _, s := range m {
		if s.private != "" {
			discardPrivate(db, qualified(s.db, s.private))
		}
	}
}
func discardPrivate(db *sql.DB, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+name); err != nil {
		log.Printf("清理 %s 失败: %v", name, err)
	}
}
func checkDestination(ctx context.Context, db *sql.DB, schema, name string) (bool, error) {
	var engine sql.NullString
	err := db.QueryRowContext(ctx, "SELECT engine FROM information_schema.tables WHERE table_schema=? AND table_name=?", schema, name).Scan(&engine)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var deps int
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.key_column_usage WHERE referenced_table_name IS NOT NULL AND ((table_schema=? AND table_name=?) OR (referenced_table_schema=? AND referenced_table_name=?))`, schema, name, schema, name).Scan(&deps)
	if err != nil {
		return false, err
	}
	if deps != 0 || engine.String != "InnoDB" {
		return false, fmt.Errorf("目标 %s 不支持安全切换，请检查引擎和外键", qualified(schema, name))
	}
	return true, nil
}

// MySQL DDL implicitly commits. Publish the BI receipt in the same RENAME
// as the data, so a crash cannot expose one without the other.
func (s *fullStage) publish(ctx context.Context, w *MySQLWriter, receipt string) error {
	exists, err := checkDestination(ctx, w.db, s.db, s.name)
	if err != nil {
		return err
	}
	if exists != s.exists {
		return fmt.Errorf("同步期间目标表存在状态变化")
	}
	live := qualified(s.db, s.name)
	old := qualified(s.db, "_dt_old_"+privateID())
	rename := "RENAME TABLE "
	if exists {
		rename += live + " TO " + old + ", "
	}
	rename += qualified(s.db, s.private) + " TO " + live
	if receipt != "" {
		rename += ", " + qualified(w.biDatabase, receipt) + " TO " + qualified(w.biDatabase, "_dt_ready_"+privateID())
	}
	if _, err = w.db.ExecContext(ctx, rename); err != nil {
		return fmt.Errorf("切换 %s 失败，请核对表状态: %w", live, err)
	}
	s.private = ""
	if exists {
		discardPrivate(w.db, old)
	}
	return nil
}

func createFullReceipt(ctx context.Context, w *MySQLWriter, name string) error {
	_, err := w.db.ExecContext(ctx, "CREATE TABLE "+qualified(w.biDatabase, name)+" (id char(36) PRIMARY KEY,payload longtext NOT NULL,queued_at timestamp(6) DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB COMMENT='DataTrace full receipt v1'")
	return err
}
func (b *BI) drainFullReceipts(ctx context.Context, db *sql.DB, schema string) error {
	rows, err := db.QueryContext(ctx, `SELECT table_name FROM information_schema.tables WHERE table_schema=? AND table_comment='DataTrace full receipt v1' AND table_name REGEXP '^_dt_ready_[0-9a-f]{32}$'`, schema)
	if err != nil {
		return err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		tables = append(tables, qualified(schema, name))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, table := range tables {
		if err := b.drainTable(ctx, db, table); err != nil {
			return err
		}
		discardPrivate(db, table)
	}
	return nil
}
