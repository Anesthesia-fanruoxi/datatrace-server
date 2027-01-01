package services

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"
)

// Same shape and batch size as mall_goods.goods. Compare execution modes
// within the same process and check all rows before discarding the test schema.
func BenchmarkFullInsert(b *testing.B) {
	dsn := os.Getenv("DATATRACE_TEST_MYSQL_DSN")
	if dsn == "" {
		b.Skip("requires isolated MySQL")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	schema := "dt_insert_" + privateID()
	ctx := context.Background()
	exec := func(q string) {
		b.Helper()
		if _, err := db.ExecContext(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	exec("CREATE DATABASE " + schema)
	defer db.Exec("DROP DATABASE " + schema)
	table := qualified(schema, "goods")
	exec("CREATE TABLE " + table + " (id bigint primary key,goods_no varchar(20),name varchar(80),category varchar(32),brand varchar(32),price decimal(10,2),stock int,status tinyint,created_at datetime) ENGINE=InnoDB")
	names := []string{"id", "goods_no", "name", "category", "brand", "price", "stock", "status", "created_at"}
	const size = 3000
	rows := make([][]any, size)
	for i := range rows {
		rows[i] = []any{nil, []byte(fmt.Sprintf("SKU-%012d", i)), []byte("sample product 旅行装"), []byte("category"), []byte("brand"), []byte("321.50"), int64(12), int64(1), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	}
	for _, cached := range []bool{false, true} {
		b.Run(fmt.Sprintf("reuse=%t", cached), func(b *testing.B) {
			exec("TRUNCATE TABLE " + table)
			w := NewMySQLWriter(db)
			b.ReportAllocs()
			b.ResetTimer()
			for j := 0; j < b.N; j++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				w.tx = tx
				var stmt insertBatch
				for k := 0; k < 4; k++ {
					for i := range rows {
						rows[i][0] = int64((4*j+k)*size + i)
					}
					if cached {
						err = stmt.exec(ctx, tx, schema, "goods", names, rows, size)
					} else {
						err = w.BatchInsert(ctx, schema, "goods", names, rows)
					}
					if err != nil {
						tx.Rollback()
						b.Fatal(err)
					}
				}
				if err = tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			var count int
			if err := db.QueryRow("SELECT COUNT(*) FROM " + table + " WHERE price=321.50 AND stock=12 AND name='sample product 旅行装'").Scan(&count); err != nil || count != b.N*4*size {
				b.Fatal(err, count)
			}
			b.ReportMetric(float64(count)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}

func TestInsertBatchMySQL(t *testing.T) {
	dsn := os.Getenv("DATATRACE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	must(err)
	defer db.Close()
	schema := "dt_batch_" + privateID()
	_, err = db.ExecContext(ctx, "CREATE DATABASE "+schema)
	must(err)
	defer db.Exec("DROP DATABASE " + schema)
	table := qualified(schema, "items")
	_, err = db.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, payload VARBINARY(15)) ENGINE=InnoDB")
	must(err)
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	defer tx.Rollback()
	var batch insertBatch
	write := func(rows ...[]any) error {
		return batch.exec(ctx, tx, schema, "items", []string{"id", "payload"}, rows, 2)
	}
	must(write([]any{1, nil}, []any{2, []byte{0, 255}}))
	stmt := batch.stmt
	if stmt == nil {
		t.Fatal("missing prepared statement")
	}
	must(write([]any{3, []byte{}}))
	must(write([]any{4, "a"}, []any{5, "b"}))
	if batch.stmt != stmt {
		t.Fatal("statement lost after partial batch")
	}
	if write([]any{6, "c"}, []any{1, "duplicate"}) == nil {
		t.Fatal("duplicate key ignored")
	}
	if write([]any{7}) == nil {
		t.Fatal("bad column count ignored")
	}
	for _, v := range batch.args {
		if v != nil {
			t.Fatal("retained payload")
		}
	}
	must(tx.Commit())
	var count int
	must(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE (id=1 AND payload IS NULL) OR (id=2 AND HEX(payload)='00FF') OR (id=3 AND LENGTH(payload)=0) OR id IN (4,5)").Scan(&count))
	if count != 5 {
		t.Fatal(count)
	}
}

func TestLoadRowsMySQL(t *testing.T) {
	dsn := os.Getenv("DATATRACE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("mysql", dsn)
	must(err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var enabled bool
	must(db.QueryRowContext(ctx, "SELECT @@local_infile").Scan(&enabled))
	if !enabled {
		t.Skip("local_infile disabled")
	}
	schema := "dt_load_" + privateID()
	_, err = db.ExecContext(ctx, "CREATE DATABASE "+schema)
	must(err)
	defer db.Exec("DROP DATABASE " + schema)
	table := qualified(schema, "items")
	_, err = db.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, payload VARCHAR(40),ts DATETIME(6)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")
	must(err)
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC)
	text := "中\t\n\r\x1a\x00\\N\\\\"
	write := func(rows [][]any) error {
		tx, err := db.BeginTx(ctx, nil)
		must(err)
		defer tx.Rollback()
		buf, ok := encodeLoad(nil, rows, 3)
		if !ok {
			t.Fatal("encode failed")
		}
		if err := loadRows(ctx, tx, schema, "items", []string{"id", "payload", "ts"}, buf, len(rows)); err != nil {
			return err
		}
		return tx.Commit()
	}
	must(write([][]any{{int64(1), []byte(text), stamp}, {int64(2), nil, nil}, {int64(3), "", nil}, {int64(4), `\N`, nil}}))
	if write([][]any{{int64(5), "ok", nil}, {int64(1), "duplicate", nil}}) == nil {
		t.Fatal("duplicate accepted")
	}
	if write([][]any{{int64(6), fmt.Sprintf("%060d", 1), nil}}) == nil {
		t.Fatal("truncation accepted")
	}
	var n int
	must(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE (id=1 AND BINARY payload=? AND ts=?) OR (id=2 AND payload IS NULL) OR (id=3 AND LENGTH(payload)=0) OR (id=4 AND payload=?)", text, stamp, `\N`).Scan(&n))
	if n != 4 {
		t.Fatal(n)
	}
	must(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&n))
	if n != 4 {
		t.Fatal(n)
	}
}
func TestLoadTypeGate(t *testing.T) {
	if loadable([]ColumnInfo{{Type: "varbinary(32)"}}) || !loadable([]ColumnInfo{{Type: "bigint unsigned"}, {Type: "varchar(30)"}}) {
		t.Fatal("type gate")
	}
	if _, ok := encodeLoad(nil, [][]any{{time.Time{}}}, 1); ok {
		t.Fatal("zero time should use INSERT")
	}
}
