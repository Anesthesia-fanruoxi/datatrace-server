package services

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

type route struct {
	db, table string
	fields    []string
}
type ConsumerMapper struct{ routes map[string]route }

func mapperFor(cfg *TaskConfig, id string) *ConsumerMapper {
	m := &ConsumerMapper{routes: map[string]route{}}
	for _, db := range cfg.GetEffectiveMappings(id) {
		for _, t := range db.Tables {
			m.routes[TableKey(db.SourceDB, t.SourceTable)] = route{db.TargetDB, t.TargetTable, t.Columns}
		}
	}
	return m
}
func BuildMapperFromConfig(cfg *TaskConfig) *ConsumerMapper {
	id := ""
	if len(cfg.Targets) == 1 {
		id = cfg.Targets[0].TargetID
	}
	return mapperFor(cfg, id)
}
func (m *ConsumerMapper) MapTable(db, table string) (string, string) {
	r := m.routes[TableKey(db, table)]
	return r.db, r.table
}
func (r route) project(row map[string]any) (map[string]any, error) {
	if len(r.fields) == 0 || row == nil {
		return row, nil
	}
	out := map[string]any{}
	for _, name := range r.fields {
		val, ok := row[name]
		if !ok {
			return nil, fmt.Errorf("缺少映射字段 %s", name)
		}
		out[name] = val
	}
	return out, nil
}
func statusKey(id, db, table string) string { return id + "/" + db + "." + table }

const checkpointTable = "_datatrace_checkpoint"

func validatePlan(ctx context.Context, source *sql.DB, cfg *TaskConfig, targets []TargetInfo) error {
	if len(targets) == 0 {
		return fmt.Errorf("缺少目标")
	}
	switch cfg.SyncConfig.TableExistsStrategy {
	case "", "drop", "delete", "truncate", "append", "structure_only":
	default:
		return fmt.Errorf("未知初始化策略")
	}
	switch cfg.SyncConfig.ErrorStrategy {
	case "", "skip", "pause", "stop":
	default:
		return fmt.Errorf("未知错误策略")
	}
	if cfg.Runtime.Workers < 0 || cfg.Runtime.Workers > 32 || cfg.Runtime.BatchSize < 0 || cfg.Runtime.BatchSize > 1000000 || cfg.SyncConfig.TableTimeoutMinutes < 0 || cfg.SyncConfig.TableTimeoutMinutes > 525600 {
		return fmt.Errorf("并发数、批次或超时设置超出范围")
	}
	var uuid string
	if err := source.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err != nil {
		return err
	}
	sources := map[string]bool{}
	dest := map[string]bool{}
	ids := map[string]bool{}
	for _, t := range targets {
		for _, m := range cfg.GetEffectiveMappings(t.ID) {
			for _, table := range m.Tables {
				sources[strings.ToLower(TableKey(m.SourceDB, table.SourceTable))] = true
			}
		}
	}
	for _, t := range targets {
		if ids[t.ID] {
			return fmt.Errorf("重复目标 %s", t.ID)
		}
		ids[t.ID] = true
		db, err := sql.Open("mysql", t.DSN)
		if err != nil {
			return err
		}
		var targetUUID string
		err = db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&targetUUID)
		defer db.Close()
		if err != nil {
			return fmt.Errorf("目标 %s: %w", t.Name, err)
		}
		seen := map[string]bool{}
		for _, m := range cfg.GetEffectiveMappings(t.ID) {
			if m.TargetDB == "" || strings.ContainsAny(m.TargetDB, "\x00`") || len(m.Tables) == 0 {
				return fmt.Errorf("目标库映射为空或名称无效")
			}
			engines, err := sourceEngines(ctx, source, m)
			if err != nil {
				return fmt.Errorf("读取源库表引擎失败: %w", err)
			}
			for _, table := range m.Tables {
				if cfg.SyncConfig.TableExistsStrategy != "drop" && cfg.SyncConfig.TableExistsStrategy != "structure_only" {
					var engine sql.NullString
					err := db.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", m.TargetDB, table.TargetTable).Scan(&engine)
					if err != nil && err != sql.ErrNoRows {
						return err
					}
					if err == nil && engine.String != "InnoDB" {
						return fmt.Errorf("目标 %s.%s 必须使用 InnoDB", m.TargetDB, table.TargetTable)
					}
				}
				for _, name := range []string{m.SourceDB, m.TargetDB, table.SourceTable, table.TargetTable} {
					if name == "" || strings.ContainsAny(name, "`\x00") {
						return fmt.Errorf("无效库表名称 %q", name)
					}
				}
				src := TableKey(m.SourceDB, table.SourceTable)
				dst := strings.ToLower(TableKey(m.TargetDB, table.TargetTable))
				if seen[src] || dest[targetUUID+dst] || strings.EqualFold(table.TargetTable, checkpointTable) || strings.EqualFold(table.SourceTable, checkpointTable) || (uuid == targetUUID && sources[dst]) {
					return fmt.Errorf("源目标重叠、重复或保留表名: %s → %s", src, dst)
				}
				seen[src] = true
				dest[targetUUID+dst] = true
				engine, ok := engines[table.SourceTable]
				// Fall back to MySQL name matching on case-insensitive instances.
				if !ok {
					if err := source.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", m.SourceDB, table.SourceTable).Scan(&engine); err != nil {
						return fmt.Errorf("无法读取源表 %s: %w", src, err)
					}
				}
				if engine != "InnoDB" {
					return fmt.Errorf("%s 不支持 InnoDB 一致快照", src)
				}
				if len(table.Columns) > 0 {
					cols, err := NewMySQLReader(source).GetColumns(ctx, m.SourceDB, table.SourceTable)
					if err != nil {
						return err
					}
					if len(filterColumns(cols, table.Columns)) != len(table.Columns) {
						return fmt.Errorf("%s 字段重复或不存在", src)
					}
				}
			}
		}
		if len(seen) == 0 {
			return fmt.Errorf("目标 %s 未选择表", t.Name)
		}
	}
	return nil
}
func projectedKeys(pk, fields []string) []string {
	for _, k := range pk {
		if len(fields) > 0 && !slices.Contains(fields, k) {
			return nil
		}
	}
	return pk
}

// Batch metadata requests so validation does not pay one network round trip per table.
func sourceEngines(ctx context.Context, db *sql.DB, m DatabaseMapping) (map[string]string, error) {
	engines := make(map[string]string, len(m.Tables))
	for chunk := range slices.Chunk(m.Tables, 512) {
		args := make([]any, 1, len(chunk)+1)
		args[0] = m.SourceDB
		for _, t := range chunk {
			args = append(args, t.SourceTable)
		}
		query := "SELECT TABLE_NAME, COALESCE(ENGINE,'') FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME IN (?" + strings.Repeat(",?", len(chunk)-1) + ")"
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var name, engine string
			if err = rows.Scan(&name, &engine); err != nil {
				rows.Close()
				return nil, err
			}
			engines[name] = engine
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}
	return engines, nil
}
