package services

import (
	"context"

	"errors"
	"fmt"
	driver "github.com/go-sql-driver/mysql"
	"log"
	"slices"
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
	Payload    int64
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
		stage := writer.stages[key]
		dest := targetTable
		if stage != nil {
			if stage.db != targetDB || stage.name != targetTable || stage.private == "" {
				return fmt.Errorf("暂存表映射不匹配 %s", key)
			}
			dest = stage.private
		}
		var total int64
		_ = reader.db.QueryRowContext(ctx, "SELECT COALESCE(TABLE_ROWS,0) FROM information_schema.tables WHERE table_schema=? AND table_name=?", sourceDB, sourceTable).Scan(&total)
		e.progressMgr.StartTargetTable(taskID, targetID, key, total)
		size := min(reader.EstimateBatchSize(ctx, sourceDB, sourceTable, batchSize), 10000, 65535/len(names))
		if size < 1 {
			return fmt.Errorf("列数超出批量写入上限")
		}
		tx, err := writer.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { tx.Rollback() }()
		var batch insertBatch
		useLoad := writer.loadData && writer.directDrop && !writer.skip && stage == nil && e.staging == nil && loadable(filterColumns(columns, fields))
		var raw []byte
		var skipped, payload int64
		var initial tableDigest
		if writer.appendMode {
			start := time.Now()
			initial, err = digest(ctx, tx, targetDB, dest, names, "")
			perf.verify(start)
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
			var err error
			if useLoad {
				raw, useLoad = encodeLoad(raw[:0], rows, len(names))
			}
			if useLoad {
				err = loadRows(ctx, tx, targetDB, dest, names, raw, len(rows))
			} else {
				err = batch.exec(ctx, tx, targetDB, dest, names, rows, size)
			}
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
			payload += payloadSize(rows)
			result.Payload = payload
			perf.batch(rows, false)
			result.SyncedRows += int64(len(rows))
			return nil
		}
		var committed, committedBytes int64
		// Amortize slow fsyncs on narrow rows, but bound undo for wide rows.
		limit := min(int64(size)*4, 50000)
		var transactions int64
		direct := writer.directDrop && stage == nil && e.staging == nil
		b := e.metrics.analytics()
		dim := BIDim{taskID, writer.biSourceID, targetID, sourceDB, sourceTable, targetDB, targetTable, "full"}
		commitBatch := func() error {
			delta := BICount{Inserts: result.SyncedRows - committed, Payload: payload - committedBytes, Transactions: 1}
			if direct && delta.Inserts > 0 && b != nil {
				if err := queueBI(ctx, tx, writer.biDatabase, []biBucket{{Stamp: time.Now().UnixMilli(), BIDim: dim, BICount: delta}}); err != nil {
					return err
				}
			}
			start := time.Now()
			err := tx.Commit()
			perf.update(func(d *SyncPerformance) {
				d.CommitMS += ms(start)
				if err == nil {
					if stage != nil {
						d.Staged += result.SyncedRows - committed
					} else if e.staging != nil || direct {
						d.Committed += result.SyncedRows - committed
					}
				}
			})
			if err != nil {
				return err
			}
			if direct && delta.Inserts > 0 {
				b.commit(taskID, targetID, delta, start, 0)
				if e.metrics != nil {
					e.metrics.AddOps(map[string]opCounts{TableKey(targetDB, targetTable): {Insert: delta.Inserts}})
				}
			}
			if (stage != nil || direct) && time.Since(start) > 25*time.Millisecond {
				limit = min(limit*2, 50000)
			}
			committedBytes = payload
			committed = result.SyncedRows
			transactions++
			return nil
		}
		write := func(rows [][]any) error {
			e.metrics.analytics().read(taskID, targetID, int64(len(rows)))
			for len(rows) > 0 {
				n := min(len(rows), 10000, 65535/len(names))
				if err := insert(rows[:n]); err != nil {
					return err
				}
				if e.staging != nil || (stage != nil || direct) && (result.SyncedRows-committed >= limit || payload-committedBytes >= 32<<20) {
					if err := commitBatch(); err != nil {
						return err
					}
					if e.staging != nil {
						e.staging.progress(result.SyncedRows, max(total, result.SyncedRows))
					}
					next, err := writer.db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					tx = next
					batch.stmt = nil // Commit closed the previous transaction’s statement.
				}
				rows = rows[n:]
			}
			e.progressMgr.UpdateTargetTableProgress(taskID, targetID, key, result.SyncedRows)
			return nil
		}
		src, err := reader.scanFull(ctx, qualified(sourceDB, sourceTable), columns, pk, names, size, write)
		if err != nil {
			return err
		}
		total = src.count
		result.TotalRows = total
		e.progressMgr.StartTargetTable(taskID, targetID, key, total)
		if e.staging != nil {
			e.staging.progress(result.SyncedRows, total)
		}
		if err := waitForResume(ctx); err != nil {
			return err
		}
		start := time.Now()
		var dst tableDigest
		if stage != nil && len(src.parts) > 1 && slices.Contains(names, pk[0]) {
			for i, where := range src.ranges {
				var part tableDigest
				part, err = digest(ctx, tx, targetDB, dest, names, where)
				if err != nil {
					break
				}
				if part != src.parts[i] {
					err = fmt.Errorf("表 %s 第 %d 分片内容校验不一致，源 %d 行，目标 %d 行", key, i+1, src.parts[i].count, part.count)
					break
				}
				dst.count += part.count
				dst.sum += part.sum
				dst.xor ^= part.xor
			}
		} else {
			dst, err = digest(ctx, tx, targetDB, dest, names, "")
		}
		perf.verify(start)
		if err != nil {
			return fmt.Errorf("目标内容校验失败: %w", err)
		}
		if result.SyncedRows+skipped != total || dst.count != initial.count+result.SyncedRows {
			return fmt.Errorf("行数校验失败，源 %d，写入 %d，目标新增 %d", total, result.SyncedRows, dst.count-initial.count)
		}
		if skipped == 0 && (dst.sum != initial.sum+src.sum || dst.xor != (initial.xor^src.xor)) {
			if direct {
				return fmt.Errorf("表 %s 内容校验不一致，已提交 %d 行，须重新删表同步", key, committed)
			}
			return fmt.Errorf("表 %s 内容校验不一致，已取消本表写入", key)
		}
		if err := waitForResume(ctx); err != nil {
			return err
		}
		receipt := ""
		n := BICount{Inserts: result.SyncedRows, Skipped: skipped, Payload: payload, Transactions: transactions + 1}
		if b != nil && e.staging == nil && !direct {

			box := biOutbox
			if stage != nil {
				box = "_dt_pending_" + privateID()
				if err := createFullReceipt(ctx, writer, box); err != nil {
					return err
				}
				receipt = box
				defer discardPrivate(writer.db, qualified(writer.biDatabase, box))
			}
			if err := queueBITo(ctx, tx, writer.biDatabase, box, []biBucket{{Stamp: time.Now().UnixMilli(), BIDim: dim, BICount: n}}); err != nil {
				return err
			}
		}
		start = time.Now()
		if err := commitBatch(); err != nil {
			return err
		}
		if stage != nil {
			if err := stage.publish(ctx, writer, receipt); err != nil {
				return err
			}
		}
		if e.staging == nil && !direct {
			perf.update(func(d *SyncPerformance) { d.Committed += result.SyncedRows })
			if e.metrics != nil {
				e.metrics.AddOps(map[string]opCounts{TableKey(targetDB, targetTable): {Insert: result.SyncedRows, Skipped: skipped}})
			}
			if b != nil {
				b.commit(taskID, targetID, n, start, 0)
				if skipped > 0 {
					b.alert(taskID, "skipped", float64(skipped), "全量跳过行数")
				}
			}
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
