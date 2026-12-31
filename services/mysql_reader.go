package services

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"
)

// MySQLReader 分批读取器
type MySQLReader struct {
	db       *sql.DB
	snapshot *readSnapshot
	perf     *syncPerf
}

// NewMySQLReader 创建读取器
func NewMySQLReader(db *sql.DB) *MySQLReader {
	return &MySQLReader{db: db}
}

// ColumnInfo 列信息
type ColumnInfo struct {
	Name     string
	Type     string
	Nullable bool
	Key      string
}

// GetColumns 获取表列信息
func (r *MySQLReader) GetColumns(ctx context.Context, database, table string) ([]ColumnInfo, error) {
	query := fmt.Sprintf("SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION")
	rows, err := r.db.QueryContext(ctx, query, database, table)
	if err != nil {
		return nil, fmt.Errorf("获取列信息失败: %w", err)
	}
	defer rows.Close()

	var columns []ColumnInfo
	for rows.Next() {
		var col ColumnInfo
		var nullable, key string
		if err := rows.Scan(&col.Name, &col.Type, &nullable, &key); err != nil {
			return nil, err
		}
		col.Nullable = nullable == "YES"
		col.Key = key
		columns = append(columns, col)
	}
	return columns, rows.Err()
}

// GetRowCount 获取表行数
func (r *MySQLReader) GetRowCount(ctx context.Context, database, table string) (int64, error) {
	query := fmt.Sprintf("SELECT COUNT(*) FROM `%s`.`%s`", database, table)
	var count int64
	conn, release, err := r.dataSource(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	start := time.Now()
	defer r.perf.update(func(d *SyncPerformance) { d.CountMS += ms(start) })
	err = conn.QueryRowContext(ctx, query).Scan(&count)
	return count, err
}

// GetCreateTableDDL 获取建表 DDL
func (r *MySQLReader) GetCreateTableDDL(ctx context.Context, database, table string) (string, error) {
	query := fmt.Sprintf("SHOW CREATE TABLE `%s`.`%s`", database, table)
	var name, ddl string
	err := r.db.QueryRowContext(ctx, query).Scan(&name, &ddl)
	if err != nil {
		return "", fmt.Errorf("获取DDL失败: %w", err)
	}
	return ddl, nil
}

// GetForeignKeys 获取表的外键关系
func (r *MySQLReader) GetForeignKeys(ctx context.Context, database string, tables []string) ([]ForeignKeyInfo, error) {
	if len(tables) == 0 {
		return nil, nil
	}

	placeholders := make([]string, len(tables))
	args := make([]interface{}, 0, len(tables)+1)
	args = append(args, database)
	for i, t := range tables {
		placeholders[i] = "?"
		args = append(args, t)
	}

	query := fmt.Sprintf(`SELECT TABLE_NAME, REFERENCED_TABLE_NAME 
		FROM information_schema.KEY_COLUMN_USAGE 
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN (%s) 
		AND REFERENCED_TABLE_NAME IS NOT NULL`,
		strings.Join(placeholders, ","))

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("获取外键失败: %w", err)
	}
	defer rows.Close()

	var fks []ForeignKeyInfo
	for rows.Next() {
		var fk ForeignKeyInfo
		if err := rows.Scan(&fk.ChildTable, &fk.ParentTable); err != nil {
			return nil, err
		}
		fks = append(fks, fk)
	}
	return fks, rows.Err()
}

// GetDatabases 获取数据库列表
func (r *MySQLReader) GetDatabases(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, "SHOW DATABASES")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var dbs []string
	for rows.Next() {
		var db string
		if err := rows.Scan(&db); err != nil {
			return nil, err
		}
		dbs = append(dbs, db)
	}
	return dbs, rows.Err()
}

// EstimateBatchSize 根据表平均行大小动态计算批次行数
// targetBytes: 每批目标内存（约10MB），maxBatch: 用户配置的上限
func (r *MySQLReader) EstimateBatchSize(ctx context.Context, database, table string, maxBatch int) int {
	if maxBatch <= 0 {
		maxBatch = 20000
	}

	var avgRowLen sql.NullInt64
	query := "SELECT AVG_ROW_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?"
	err := r.db.QueryRowContext(ctx, query, database, table).Scan(&avgRowLen)
	if err != nil || !avgRowLen.Valid || avgRowLen.Int64 <= 0 {
		return maxBatch // 查不到则用上限
	}

	const targetBytes int64 = 10 * 1024 * 1024 // 10MB
	batch := int(targetBytes / avgRowLen.Int64)

	// 限制范围
	if batch < 1 {
		batch = 1
	}
	if batch > maxBatch {
		batch = maxBatch
	}
	return batch
}

// GetPrimaryKeys 获取表的主键列名（按序号排序）
func (r *MySQLReader) GetPrimaryKeys(ctx context.Context, database, table string) ([]string, error) {
	query := `SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
		ORDER BY ORDINAL_POSITION`
	rows, err := r.db.QueryContext(ctx, query, database, table)
	if err != nil {
		return nil, fmt.Errorf("获取主键失败: %w", err)
	}
	defer rows.Close()
	var pks []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, err
		}
		pks = append(pks, col)
	}
	return pks, rows.Err()
}

// ReadBatchByKeyset 基于主键游标分批读取（替代 OFFSET，性能恒定）
// cursor 为上一批最后一行的主键值，nil 表示从头开始
func (r *MySQLReader) ReadBatchByKeyset(ctx context.Context, database, table string, columns, pkCols []string, cursor []interface{}, limit int) ([][]interface{}, []interface{}, error) {
	if len(pkCols) == 0 || len(columns) == 0 || (cursor != nil && len(cursor) != len(pkCols)) {
		return nil, nil, fmt.Errorf("分页参数无效")
	}
	readCols := append([]string(nil), columns...)
	for _, pk := range pkCols {
		if !slices.Contains(readCols, pk) {
			readCols = append(readCols, pk)
		}
	}
	cols := make([]string, len(readCols))
	for i, c := range readCols {
		cols[i] = ident(c)
	}
	conn, release, err := r.dataSource(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer release()
	start := time.Now()
	defer r.perf.update(func(d *SyncPerformance) { d.ReadMS += ms(start); d.Reads++ })
	pkOrder := quoteColumns(pkCols)

	var query string
	var args []interface{}

	if cursor == nil {
		query = fmt.Sprintf("SELECT %s FROM `%s`.`%s` ORDER BY %s LIMIT ?",
			strings.Join(cols, ","), database, table, pkOrder)
		args = []interface{}{limit}
	} else {
		where := buildPKWhere(pkCols)
		query = fmt.Sprintf("SELECT %s FROM `%s`.`%s` WHERE %s ORDER BY %s LIMIT ?",
			strings.Join(cols, ","), database, table, where, pkOrder)
		// 复合主键 WHERE 每个条件组都需要完整的 cursor 值
		args = make([]interface{}, 0, len(cursor)*len(cursor)+1)
		for i := 0; i < len(pkCols); i++ {
			args = append(args, cursor[:i+1]...)
		}
		args = append(args, limit)
	}

	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("读取数据失败: %w", err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, nil, err
	}

	// 建立主键列名 → 结果集索引的映射
	pkIdxMap := make(map[string]int, len(pkCols))
	for _, pk := range pkCols {
		for i, ct := range colTypes {
			if ct.Name() == pk {
				pkIdxMap[pk] = i
				break
			}
		}
	}

	var result [][]interface{}
	var lastPKValues []interface{}
	scanArgs := make([]interface{}, len(colTypes))
	for rows.Next() {
		values := make([]interface{}, len(colTypes))

		for i := range values {
			scanArgs[i] = &values[i]
		}
		if err := rows.Scan(scanArgs...); err != nil {
			return nil, nil, err
		}
		result = append(result, values)
	}
	if len(result) > 0 {
		values := result[len(result)-1]
		lastPKValues = make([]interface{}, len(pkCols))
		for i, pk := range pkCols {
			if idx, ok := pkIdxMap[pk]; ok {
				lastPKValues[i] = values[idx]
			}
		}
	}
	if len(readCols) != len(columns) {
		for i := range result {
			result[i] = result[i][:len(columns)]
		}
	}
	return result, lastPKValues, rows.Err()
}

// buildPKWhere 构建主键游标 WHERE 条件
// 单列: "pk > ?"
// 多列: "(pk1 > ? OR (pk1 = ? AND pk2 > ?) OR ...)"
func buildPKWhere(pkCols []string) string {
	if len(pkCols) == 1 {
		return ident(pkCols[0]) + " > ?"
	}
	var parts []string
	for i := 0; i < len(pkCols); i++ {
		var conds []string
		for j := 0; j < i; j++ {
			conds = append(conds, ident(pkCols[j])+" = ?")
		}
		conds = append(conds, ident(pkCols[i])+" > ?")
		parts = append(parts, strings.Join(conds, " AND "))
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

// quoteColumns 用反引号包裹列名并用逗号连接
func quoteColumns(cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = ident(c)
	}
	return strings.Join(quoted, ",")
}

// GetTables 获取指定数据库的表列表
func (r *MySQLReader) GetTables(ctx context.Context, database string) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, fmt.Sprintf("SHOW TABLES FROM `%s`", database))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, rows.Err()
}
