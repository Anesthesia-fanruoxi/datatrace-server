package services

import (
	"fmt"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"strings"
)

func (l *BinlogListener) OnTableChanged(_ *replication.EventHeader, db, table string) error {
	if _, ok := l.sink.mapper.routes[TableKey(db, table)]; ok {
		l.changed = true
	}
	return nil
}

// Only restore a parsed column specification, never execute unfiltered source SQL.
// Destructive schema changes require an explicit new baseline.
func (l *BinlogListener) OnDDL(_ *replication.EventHeader, _ mysql.Position, e *replication.QueryEvent) error {
	if !l.changed {
		return nil
	}
	l.changed = false
	if l.tx != nil {
		return fmt.Errorf("行事务中遇到 DDL")
	}
	stmt, err := parser.New().ParseOneStmt(string(e.Query), "", "")
	if err != nil {
		return err
	}
	var name *ast.TableName
	switch q := stmt.(type) {
	case *ast.AlterTableStmt:
		name = q.Table
	case *ast.TruncateTableStmt:
		name = q.Table
	default:
		return fmt.Errorf("映射表发生不支持的 DDL %T，已停止推进位点", stmt)
	}
	db := name.Schema.String()
	if db == "" {
		db = string(e.Schema)
	}
	r, ok := l.sink.mapper.routes[TableKey(db, name.Name.String())]
	if !ok {
		return fmt.Errorf("DDL 无对应目标")
	}
	l.ddl = true
	l.ddlTable = TableKey(r.db, r.table)
	dest := qualified(r.db, r.table)
	if _, ok := stmt.(*ast.TruncateTableStmt); ok {
		// DELETE keeps the reset and checkpoint inside one transaction.
		l.tx, err = l.sink.db.BeginTx(l.ctx, nil)
		if err != nil {
			return err
		}
		_, err = l.tx.ExecContext(l.ctx, "DELETE FROM "+dest)
		return err
	}
	alter := stmt.(*ast.AlterTableStmt)
	if len(alter.Specs) != 1 {
		return fmt.Errorf("复合 ALTER 需要重新核对表结构")
	}
	spec := alter.Specs[0]
	if (spec.Tp != ast.AlterTableAddColumns && spec.Tp != ast.AlterTableModifyColumn) || len(spec.NewColumns) != 1 {
		return fmt.Errorf("仅自动同步 ADD COLUMN 和 MODIFY COLUMN，其余 ALTER 需要重新建立基线")
	}
	col := spec.NewColumns[0].Name.Name.String()
	if len(r.fields) > 0 {
		found := false
		for _, k := range r.fields {
			if k == col {
				found = true
			}
		}
		if !found {
			return nil
		}
	}
	var sql strings.Builder
	if err := spec.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sql)); err != nil {
		return err
	}
	_, err = l.sink.db.ExecContext(l.ctx, "ALTER TABLE "+dest+" "+sql.String())
	return err
}
