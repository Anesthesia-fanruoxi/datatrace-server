package services

import (
	"context"

	"errors"
	"fmt"
	driver "github.com/go-sql-driver/mysql"
	"log"
	"sync"
	"time"
)

// SyncEngine 全量同步引擎
type SyncEngine struct {
	// Only private staging tables may commit individual batches.
	staging     *liveJob
	progressMgr *TaskProgressManager
	eventBus    *EventBus
	metrics     *SyncMetrics
}

// SetMetrics 配置同步量统计器（可选）。
func (e *SyncEngine) SetMetrics(metrics *SyncMetrics) {
	e.metrics = metrics
}

// NewSyncEngine 创建同步引擎
func NewSyncEngine(progressMgr *TaskProgressManager, eventBus *EventBus) *SyncEngine {
	return &SyncEngine{
		progressMgr: progressMgr,
		eventBus:    eventBus,
	}
}

// SyncTableResult 单表同步结果
type SyncTableResult struct {
	Database   string
	Table      string
	TotalRows  int64
	SyncedRows int64
	Error      error
}

// TableSyncTask 单表同步任务参数
type TableSyncTask struct {
	SourceDB    string
	SourceTable string
	TargetDB    string
	TargetTable string
	Fields      []string
	BatchSize   int
}

// SyncTableForTarget 同步单表（带 per-target 进度追踪）
func (e *SyncEngine) SyncTableForTarget(ctx context.Context, reader *MySQLReader, writer *MySQLWriter,
	sourceDB, sourceTable, targetDB, targetTable string,
	fields []string, batchSize int, taskID, targetID string, tableTimeoutMin int,
	publishFn func(string, string, string),
	onTableComplete func(taskID, targetTable, sourceTable, status string)) (result *SyncTableResult) {
	if tableTimeoutMin > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(tableTimeoutMin)*time.Minute)
		defer cancel()
	}
	perf := e.progressMgr.performance(taskID)
	localReader := *reader
	localReader.perf = perf
	reader = &localReader
	perf.update(func(d *SyncPerformance) {
		if d.Started.IsZero() {
			d.Started = time.Now()
			d.Readers = 1
			if reader.snapshot != nil {
				d.Readers = len(reader.snapshot.all)
			}
		}
	})
	key := TableKey(sourceDB, sourceTable)
	result = &SyncTableResult{Database: sourceDB, Table: sourceTable}
	defer func() {
		if r := recover(); r != nil {
			result.Error = fmt.Errorf("同步异常: %v", r)
		}
		status := "completed"
		if result.Error != nil {
			status = "failed"
			e.progressMgr.FailTargetTable(taskID, targetID, key, result.Error.Error())
		} else {
			e.progressMgr.CompleteTargetTable(taskID, targetID, key)
		}
		e.notifyTableFinished(taskID, targetTable, sourceTable, status, result.Error, publishFn, onTableComplete)
	}()
	result.Error = func() error {
		if err := waitForResume(ctx); err != nil {
			return err
		}
		columns, err := reader.GetColumns(ctx, sourceDB, sourceTable)
		if err != nil {
			return err
		}
		var names []string
		for _, c := range filterColumns(columns, fields) {
			names = append(names, c.Name)
		}
		if len(names) == 0 || (len(fields) > 0 && len(names) != len(fields)) {
			return fmt.Errorf("同步字段为空、重复或不存在")
		}
		pk, err := reader.GetPrimaryKeys(ctx, sourceDB, sourceTable)
		if err != nil {
			return err
		}
		total, err := reader.GetRowCount(ctx, sourceDB, sourceTable)
		if err != nil {
			return err
		}
		result.TotalRows = total
		if e.staging != nil {
			e.staging.progress(0, total)
		}
		e.progressMgr.StartTargetTable(taskID, targetID, key, total)
		size := 0
		if total > 0 {
			size = reader.EstimateBatchSize(ctx, sourceDB, sourceTable, batchSize)
		}
		tx, err := writer.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { tx.Rollback() }()
		local := *writer
		local.tx = tx
		count := func() (int64, error) {
			defer perf.verify(time.Now())
			var n int64
			err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+qualified(targetDB, targetTable)).Scan(&n)
			return n, err
		}
		var base, skipped int64
		var initial tableDigest
		if writer.appendMode {
			start := time.Now()
			initial, err = digest(ctx, tx, targetDB, targetTable, names)
			perf.verify(start)
			if err != nil {
				return err
			}
			base, err = count()
			if err != nil {
				return err
			}
		}
		var insert func([][]any) error
		insert = func(rows [][]any) error {
			if err := waitForResume(ctx); err != nil {
				return err
			}
			start := time.Now()
			err := local.BatchInsert(ctx, targetDB, targetTable, names, rows)
			perf.update(func(d *SyncPerformance) { d.WriteMS += ms(start); d.Writes++ })
			if err != nil {
				var me *driver.MySQLError
				if !writer.skip || !errors.As(err, &me) || !rowError(me.Number) {
					return err
				}
				if len(rows) == 1 {
					skipped++
					if skipped == 1 && publishFn != nil {
						publishFn(taskID, "sync_data", fmt.Sprintf("%s 跳过问题记录，错误码 %d", key, me.Number))
					}
					return nil
				}
				mid := len(rows) / 2
				if err := insert(rows[:mid]); err != nil {
					return err
				}
				return insert(rows[mid:])
			}
			perf.batch(rows, false)
			result.SyncedRows += int64(len(rows))
			return nil
		}
		var committed int64
		commit := func() error {
			start := time.Now()
			err := tx.Commit()
			perf.update(func(d *SyncPerformance) {
				d.CommitMS += ms(start)
				if err == nil {
					delta := result.SyncedRows - committed
					d.Committed += delta
					committed = result.SyncedRows
					if delta > 0 && e.metrics != nil {
						e.metrics.AddRows(delta)
					}
				}
			})
			return err
		}
		write := func(rows [][]any) error {
			for len(rows) > 0 {
				n := min(len(rows), 10000, 65535/len(names))
				if err := insert(rows[:n]); err != nil {
					return err
				}
				if e.staging != nil {
					if err := commit(); err != nil {
						return err
					}
					e.staging.progress(result.SyncedRows, total)
					next, err := writer.db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					tx = next
					local.tx = tx
				}
				rows = rows[n:]
			}
			e.progressMgr.UpdateTargetTableProgress(taskID, targetID, key, result.SyncedRows)
			return nil
		}
		// A zero count in the same read view proves there are no rows to copy.
		if total > 0 && len(pk) == 0 {
			if err := reader.stream(ctx, sourceDB, sourceTable, names, size, write); err != nil {
				return err
			}
		} else if total > 0 {
			// One batch of read-ahead, cancelled and joined before returning the source connection.
			sub, cancel := context.WithCancel(ctx)
			type batch struct {
				rows [][]any
				err  error
			}
			ch := make(chan batch)
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer close(ch)
				defer func() {
					if r := recover(); r != nil {
						select {
						case ch <- batch{err: fmt.Errorf("读取异常: %v", r)}:
						case <-sub.Done():
						}
					}
				}()
				var cur []any
				for {
					rows, next, err := reader.ReadBatchByKeyset(sub, sourceDB, sourceTable, names, pk, cur, size)
					if err == nil {
						perf.batch(rows, true)
					}
					select {
					case <-sub.Done():
						return
					case ch <- batch{rows, err}:
					}
					if err != nil || len(rows) < size {
						return
					}
					cur = next
				}
			}()
			defer func() { cancel(); <-done }()
			for b := range ch {
				if b.err != nil {
					return b.err
				}
				if err := write(b.rows); err != nil {
					return err
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		actual, err := count()
		if err != nil {
			return err
		}
		if result.SyncedRows+skipped != total || actual != base+result.SyncedRows {
			return fmt.Errorf("行数校验失败，源 %d，写入 %d，目标新增 %d", total, result.SyncedRows, actual-base)
		}
		if err := waitForResume(ctx); err != nil {
			return err
		}
		if skipped == 0 && (total > 0 || writer.appendMode) {
			var src tableDigest
			if total > 0 {
				src, err = reader.digest(ctx, sourceDB, sourceTable, names)
			}
			if err != nil {
				return fmt.Errorf("源表内容校验失败: %w", err)
			}
			start := time.Now()
			dst, err := digest(ctx, tx, targetDB, targetTable, names)
			perf.verify(start)
			if err != nil {
				return fmt.Errorf("目标内容校验失败: %w", err)
			}
			if dst.sum != initial.sum+src.sum || dst.xor != (initial.xor^src.xor) {
				return fmt.Errorf("表 %s 内容校验不一致，已取消本表写入", key)
			}
		}
		if err := waitForResume(ctx); err != nil {
			return err
		}
		if err := commit(); err != nil {
			return err
		}
		if skipped > 0 {
			return fmt.Errorf("已写入 %d 行，跳过 %d 行，请核对", result.SyncedRows, skipped)
		}
		return nil
	}()
	return result
}
func rowError(n uint16) bool {
	switch n {
	case 1048, 1062, 1264, 1265, 1292, 1366, 1406, 1451, 1452, 3819:
		return true
	}
	return false
}

// notifyTableFinished 统一发布单表结束事件（日志 + table_status），避免错误分支遗漏导致“假成功”
func (e *SyncEngine) notifyTableFinished(taskID, targetTable, sourceTable, status string, syncErr error,
	publishFn func(string, string, string),
	onTableComplete func(taskID, targetTable, sourceTable, status string)) {
	if publishFn != nil {
		var msg string
		if status == "failed" {
			reason := ""
			if syncErr != nil {
				reason = ": " + syncErr.Error()
			}
			if targetTable == sourceTable {
				msg = fmt.Sprintf("同步表 %s 失败%s", targetTable, reason)
			} else {
				msg = fmt.Sprintf("同步表 %s（源表名：%s）失败%s", targetTable, sourceTable, reason)
			}
		} else {
			if targetTable == sourceTable {
				msg = fmt.Sprintf("同步表 %s 完成", targetTable)
			} else {
				msg = fmt.Sprintf("同步表 %s（源表名：%s）完成", targetTable, sourceTable)
			}
		}
		publishFn(taskID, "sync_data", msg)
	}
	if onTableComplete != nil {
		onTableComplete(taskID, targetTable, sourceTable, status)
	}
}

// SyncTablesParallelForTarget 并发同步多张表（带 per-target 进度）
func (e *SyncEngine) SyncTablesParallelForTarget(ctx context.Context, reader *MySQLReader, writer *MySQLWriter,
	tables []TableSyncTask, workers int, taskID, targetID string, tableTimeoutMin int,
	publishFn func(string, string, string),
	onTableComplete func(taskID, targetTable, sourceTable, status string)) []SyncTableResult {

	if workers <= 0 {
		workers = 1
	}

	results := make([]SyncTableResult, len(tables))
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup

	for i, t := range tables {
		select {
		case <-ctx.Done():
			results[i] = SyncTableResult{
				Database: t.SourceDB, Table: t.SourceTable,
				Error: ctx.Err(),
			}
			e.notifyTableFinished(taskID, statusKey(targetID, t.TargetDB, t.TargetTable), t.SourceTable, "failed", ctx.Err(), publishFn, onTableComplete)
			continue
		default:
		}

		wg.Add(1)
		sem <- struct{}{}

		go func(idx int, task TableSyncTask) {
			defer wg.Done()
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					results[idx].Error = fmt.Errorf("同步异常: %v", r)
					log.Printf("[SyncEngine] panic syncing %s.%s: %v", task.SourceDB, task.SourceTable, r)
					e.notifyTableFinished(taskID, statusKey(targetID, task.TargetDB, task.TargetTable), task.SourceTable, "failed", fmt.Errorf("panic: %v", r), publishFn, onTableComplete)
				}
			}()

			result := e.SyncTableForTarget(ctx, reader, writer,
				task.SourceDB, task.SourceTable,
				task.TargetDB, task.TargetTable,
				task.Fields, task.BatchSize, taskID, targetID, tableTimeoutMin, publishFn, func(id, table, src, status string) {
					if onTableComplete != nil {
						onTableComplete(id, statusKey(targetID, task.TargetDB, table), src, status)
					}
				})
			results[idx] = *result
		}(i, t)
	}

	wg.Wait()
	return results
}

// filterColumns 根据字段选择过滤列
func filterColumns(allColumns []ColumnInfo, selectedFields []string) []ColumnInfo {
	if len(selectedFields) == 0 {
		return allColumns
	}

	fieldSet := make(map[string]bool)
	for _, f := range selectedFields {
		fieldSet[f] = true
	}

	var filtered []ColumnInfo
	for _, c := range allColumns {
		if fieldSet[c.Name] {
			filtered = append(filtered, c)
		}
	}
	return filtered
}
