package services

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
)

// ConflictError 冲突错误（目标行不存在或已被修改）
type ConflictError struct {
	Event  string
	Table  string
	Detail string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("冲突检测: %s.%s - %s", e.Event, e.Table, e.Detail)
}

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}
type EventSQLHandler struct {
	db  sqlExecutor
	ctx context.Context
}

func NewEventSQLHandler(db *sql.DB) *EventSQLHandler {
	return &EventSQLHandler{db, context.Background()}
}
func (h *EventSQLHandler) HandleUpdate(db, t string, data, old map[string]any) error {
	return h.ApplyEvent(&BinlogEvent{Type: "update", Data: data, OldData: old}, db, t)
}
func (h *EventSQLHandler) HandleDelete(db, t string, data map[string]any) error {
	return h.ApplyEvent(&BinlogEvent{Type: "delete", Data: data}, db, t)
}
func (h *EventSQLHandler) HandleInsert(db, t string, data map[string]any) error {
	return h.ApplyEvent(&BinlogEvent{Type: "insert", Data: data}, db, t)
}
func sortedNames(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
func (h *EventSQLHandler) ApplyEvent(e *BinlogEvent, db, t string) error {
	if len(e.Data) == 0 || db == "" || t == "" {
		return fmt.Errorf("无效行事件或目标映射")
	}
	table := qualified(db, t)
	var args []any
	var query string
	switch e.Type {
	case "insert", "update":
		var parts []string
		for _, k := range sortedNames(e.Data) {
			parts = append(parts, ident(k)+"=?")
			args = append(args, e.Data[k])
		}
		if e.Type == "insert" {
			query = "INSERT INTO " + table + " SET " + strings.Join(parts, ",")
		} else {
			query = "UPDATE " + table + " SET " + strings.Join(parts, ",")
		}
	case "delete":
		query = "DELETE FROM " + table
	default:
		return fmt.Errorf("未知事件 %s", e.Type)
	}
	if e.Type != "insert" {
		old := e.OldData
		if e.Type == "delete" {
			old = e.Data
		}
		keys := e.Keys
		if len(keys) == 0 {
			keys = sortedNames(old)
		}
		if len(keys) == 0 {
			return fmt.Errorf("缺少变更前行数据")
		}
		var where []string
		for _, k := range keys {
			val, ok := old[k]
			if !ok {
				return fmt.Errorf("定位字段 %s 缺失", k)
			}
			where = append(where, ident(k)+" <=> ?")
			args = append(args, val)
		}
		query += " WHERE " + strings.Join(where, " AND ") + " LIMIT 1"
	}
	result, err := h.db.ExecContext(h.ctx, query, args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return &ConflictError{Event: e.Type, Table: table, Detail: "未匹配唯一目标行"}
	}
	return nil
}
