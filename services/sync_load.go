package services

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

// Limit text imports to types whose wire values can round-trip using utf8mb4.
func loadable(cols []ColumnInfo) bool {
	for _, col := range cols {
		typ, _, _ := strings.Cut(col.Type, "(")
		typ, _, _ = strings.Cut(typ, " ")
		switch typ {
		case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "date", "datetime", "timestamp", "time":
		default:
			return false
		}
	}
	return len(cols) > 0
}

// Default LOAD DATA field and line delimiters are tab and LF. Escape literal
// backslashes first so a text value such as `\N` stays distinct from SQL NULL.
func appendLoadText(dst, src []byte) []byte {
	for _, c := range src {
		switch c {
		case 0:
			dst = append(dst, '\\', '0')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		case 26:
			dst = append(dst, '\\', 'Z')
		case '\\':
			dst = append(dst, '\\', '\\')
		default:
			dst = append(dst, c)
		}
	}
	return dst
}
func encodeLoad(dst []byte, rows [][]any, width int) ([]byte, bool) {
	for _, row := range rows {
		if len(row) != width {
			return nil, false
		}
		for i, value := range row {
			if i > 0 {
				dst = append(dst, '\t')
			}
			switch x := value.(type) {
			case nil:
				dst = append(dst, '\\', 'N')
			case []byte:
				dst = appendLoadText(dst, x)
			case string:
				dst = appendLoadText(dst, []byte(x))
			case int64:
				dst = strconv.AppendInt(dst, x, 10)
			case uint64:
				dst = strconv.AppendUint(dst, x, 10)
			case time.Time:
				if x.IsZero() {
					return nil, false
				}
				dst = x.AppendFormat(dst, "2006-01-02 15:04:05.999999")
			default:
				return nil, false
			}
		}
		dst = append(dst, '\n')
	}
	return dst, true
}

// A per-batch in-memory reader only. Never allow arbitrary filesystem paths.
// LOCAL can downgrade conversion errors to warnings. Reject them before commit.
func loadRows(ctx context.Context, tx *sql.Tx, db, table string, names []string, raw []byte, count int) error {
	id := privateID()
	driver.RegisterReaderHandler(id, func() io.Reader { return bytes.NewReader(raw) })
	defer driver.DeregisterReaderHandler(id)
	res, err := tx.ExecContext(ctx, "LOAD DATA LOCAL INFILE 'Reader::"+id+"' INTO TABLE "+qualified(db, table)+" CHARACTER SET utf8mb4 ("+quoteColumns(names)+")")
	if err != nil {
		return fmt.Errorf("批量导入失败: %w", err)
	}
	var warnings int
	if err := tx.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnings); err != nil {
		return err
	}
	if warnings != 0 {
		return fmt.Errorf("批量导入产生 %d 条警告，已拒绝当前事务", warnings)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(count) {
		return fmt.Errorf("导入行数不一致，期望 %d，实际 %d", count, n)
	}
	return nil
}
