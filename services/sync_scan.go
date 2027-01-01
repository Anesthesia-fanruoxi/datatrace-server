package services

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"
)

// Restrict splits to representable integer endpoints. Bounds come from the
// same snapshot pool as the scans. Open outer intervals also cover sparse keys.
func (r *MySQLReader) scanRanges(ctx context.Context, table string, columns []ColumnInfo, pk []string) ([]string, error) {
	single := []string{""}
	if r.snapshot == nil || len(pk) != 1 || len(r.snapshot.pool) < 2 {
		return single, nil
	}
	var typ string
	for _, col := range columns {
		if col.Name == pk[0] {
			typ, _, _ = strings.Cut(col.Type, "(")
			typ, _, _ = strings.Cut(typ, " ")
			break
		}
	}
	switch typ {
	case "int", "bigint", "smallint", "mediumint", "tinyint":
	default:
		return single, nil
	}
	conn, release, err := r.dataSource(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	key := ident(pk[0])
	var lo, hi sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT MIN("+key+"),MAX("+key+") FROM "+table).Scan(&lo, &hi); err != nil {
		return nil, err
	}
	lower, ok := new(big.Int).SetString(lo.String, 10)
	if !ok {
		return single, nil
	}
	upper, ok := new(big.Int).SetString(hi.String, 10)
	if !ok {
		return single, nil
	}
	// Use arbitrary precision for the full unsigned BIGINT domain. The
	// outer ranges intentionally have no lower/upper endpoint.
	span := new(big.Int).Sub(upper, lower)
	span.Add(span, big.NewInt(1))
	width := min(4, len(r.snapshot.pool)+1)
	for width > 1 && span.Cmp(big.NewInt(int64(width)*250000)) < 0 {
		width--
	}
	if width < 2 {
		return single, nil
	}
	step := new(big.Int).Quo(span, big.NewInt(int64(width)))
	ranges := make([]string, width)
	for i := range ranges {
		next := new(big.Int).Add(lower, step)
		switch i {
		case 0:
			ranges[i] = fmt.Sprintf(" WHERE %s < %s", key, next)
		case width - 1:
			ranges[i] = fmt.Sprintf(" WHERE %s >= %s", key, lower)
		default:
			ranges[i] = fmt.Sprintf(" WHERE %s >= %s AND %s < %s", key, lower, key, next)
		}
		lower = next
	}
	return ranges, nil
}

type scanDigest struct {
	tableDigest
	ranges []string
	parts  []tableDigest
}

// One bounded handoff per reader. A single writer owns the destination tx.
func (r *MySQLReader) scanFull(ctx context.Context, table string, columns []ColumnInfo, pk, names []string, size int, write func([][]any) error) (scanDigest, error) {
	var total scanDigest
	ranges, err := r.scanRanges(ctx, table, columns, pk)
	if err != nil {
		return total, err
	}
	sub, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(nil); wg.Wait() }()
	batches := make(chan [][]any, 1)
	parts := make([]tableDigest, len(ranges))
	query := "SELECT " + quoteColumns(names) + "," + rowChecksum(names) + " FROM " + table
	for i, where := range ranges {
		wg.Add(1)
		go func(i int, where string) {
			defer wg.Done()
			defer func() {
				if v := recover(); v != nil {
					cancel(fmt.Errorf("读取异常: %v", v))
				}
			}()
			if err := r.scanPart(sub, query+where, len(names), size, batches, &parts[i]); err != nil {
				cancel(err)
			}
		}(i, where)
	}
	go func() { wg.Wait(); close(batches) }()
	for batch := range batches {
		if err := context.Cause(sub); err != nil {
			return total, err
		}
		if err := write(batch); err != nil {
			return total, err
		}
	}
	total.ranges = ranges
	total.parts = parts
	for _, d := range parts {
		total.count += d.count
		total.sum += d.sum
		total.xor ^= d.xor
	}
	return total, context.Cause(sub)
}
func (r *MySQLReader) scanPart(ctx context.Context, query string, n, size int, out chan<- [][]any, d *tableDigest) error {
	conn, release, err := r.dataSource(ctx)
	if err != nil {
		return err
	}
	defer release()
	start := time.Now()
	defer func() { r.perf.update(func(p *SyncPerformance) { p.ReadMS += ms(start); p.Reads++ }) }()
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	var hash uint64
	args := make([]any, n+1)
	args[n] = &hash
	batch := make([][]any, 0, size)
	var bytes int64
	flush := func() error {
		r.perf.update(func(p *SyncPerformance) { p.ReadMS += ms(start) })
		r.perf.batch(batch, true)
		select {
		case out <- batch:
		case <-ctx.Done():
			return ctx.Err()
		}
		start = time.Now()
		batch = make([][]any, 0, size)
		bytes = 0
		return nil
	}
	for rows.Next() {
		row := make([]any, n)
		for i := range row {
			args[i] = &row[i]
		}
		if err := rows.Scan(args...); err != nil {
			return err
		}
		d.count++
		d.sum += hash
		d.xor ^= hash
		batch = append(batch, row)
		bytes += payloadSize(batch[len(batch)-1:])
		if len(batch) >= size || bytes >= 8<<20 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(batch) > 0 {
		return flush()
	}
	return nil
}
