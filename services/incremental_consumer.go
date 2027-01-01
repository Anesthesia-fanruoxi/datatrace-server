package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"errors"
	"fmt"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	driver "github.com/go-sql-driver/mysql"
	"sync"
	"time"
)

type replicaTarget struct {
	pipe                      *pipelineMeter
	job                       *liveJob
	checkpointID, database    string
	db                        *sql.DB
	id, task, version, table  string
	useGTID, skip, sameServer bool
	mapper                    *ConsumerMapper
	config                    *canal.Config
	run                       *syncRun
}
type syncRun struct {
	sourceID string
	groups   map[string]GroupStats
	dirty    bool
	position mysql.Position
	target   string
	mu       sync.Mutex
	stats    IncrementalStats
	svc      *IncrementalSync
}

func (s *replicaTarget) allowSkip(err error) bool {
	var conflict *ConflictError
	var me *driver.MySQLError
	return s.skip && (errors.As(err, &conflict) || (errors.As(err, &me) && rowError(me.Number)))
}
func (s *replicaTarget) report(ctx context.Context, p mysql.Position, rows, bytes int64, skipped error) {
	run := s.run
	run.mu.Lock()
	defer run.mu.Unlock()
	g := run.groups[s.checkpointID]
	g.File, g.Position, g.Updated, g.Retry = p.Name, p.Pos, time.Now(), 0
	if skipped != nil {
		g.Skipped += rows
	} else {
		g.Applied += rows
	}
	run.groups[s.checkpointID] = g
	st := &run.stats
	st.EventsReceived += rows
	st.LastEventTime = time.Now().Format(time.RFC3339)
	if skipped == nil {
		st.EventsApplied += rows
		st.BytesApplied += bytes
	} else {
		st.EventsFailed += rows
		if b := run.svc.metrics.analytics(); b != nil {
			b.alert(s.task, "skipped", float64(rows), "跳过行数")
		}
		st.BytesFailed += bytes
		run.svc.log(s.task, "error", fmt.Sprintf("目标 %s 已按配置跳过整个事务 (%d 行) %s: %v", s.id, rows, p, skipped))
	}
	run.dirty = true
	run.position = p
	run.target = s.id
}
func (run *syncRun) flush(ctx context.Context) {
	run.mu.Lock()
	if !run.dirty {
		run.mu.Unlock()
		return
	}
	snapshot, p, id := run.stats, run.position, run.target
	run.dirty = false
	run.mu.Unlock()
	st := &snapshot
	if err := run.svc.db.WithContext(ctx).Model(&models.SyncTask{}).Where("id = ?", st.TaskID).UpdateColumns(map[string]any{"current_binlog_file": p.Name, "current_binlog_pos": p.Pos, "incremental_events_total": st.EventsReceived, "incremental_events_applied": st.EventsApplied}).Error; err != nil && ctx.Err() == nil {
		run.svc.log(st.TaskID, "warn", fmt.Sprintf("更新增量统计失败: %v", err))
	}
	if run.svc.statsSvc != nil {
		_ = run.svc.statsSvc.UpdateStats(ctx, st)
	}
	run.svc.eventBus.Publish("incremental.stats", map[string]any{"task_id": st.TaskID, "target_id": id, "events_processed": st.EventsApplied, "events_failed": st.EventsFailed, "bytes_applied": st.BytesApplied, "bytes_failed": st.BytesFailed, "events_received": st.EventsReceived, "queue_len": 0, "file": p.Name, "pos": p.Pos})
}
func (s *replicaTarget) save(ctx context.Context, tx *sql.Tx, p mysql.Position, g string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO "+s.table+" (task_id,target_id,plan,bin_file,bin_pos,gtid) VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE plan=VALUES(plan),bin_file=VALUES(bin_file),bin_pos=VALUES(bin_pos),gtid=VALUES(gtid)", s.task, s.checkpointID, s.version, p.Name, p.Pos, g)
	return err
}

// saveBaseline 写入新基线断点，并把 Kafka 消费位点复位（切换新 topic 时从头消费）。
func (s *replicaTarget) saveBaseline(ctx context.Context, tx *sql.Tx, p mysql.Position, g string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO "+s.table+" (task_id,target_id,plan,bin_file,bin_pos,gtid,kafka_offset) VALUES (?,?,?,?,?,?,0) ON DUPLICATE KEY UPDATE plan=VALUES(plan),bin_file=VALUES(bin_file),bin_pos=VALUES(bin_pos),gtid=VALUES(gtid),kafka_offset=0", s.task, s.checkpointID, s.version, p.Name, p.Pos, g)
	return err
}
func (s *replicaTarget) load(ctx context.Context) (mysql.Position, string, error) {
	var p mysql.Position
	var g, version string
	err := s.db.QueryRowContext(ctx, "SELECT plan,bin_file,bin_pos,gtid FROM "+s.table+" WHERE task_id=? AND target_id=?", s.task, s.checkpointID).Scan(&version, &p.Name, &p.Pos, &g)
	if err != nil {
		return p, g, err
	}
	if version != s.version || p.Name == "" || p.Pos < 4 {
		return p, g, fmt.Errorf("目标 %s 位点无效或任务映射已变更", s.id)
	}
	return p, g, nil
}
func (s *replicaTarget) listen(ctx context.Context) error {
	p, g, err := s.load(ctx)
	if err != nil {
		return err
	}
	c, err := canal.NewCanal(s.config)
	if err != nil {
		return err
	}
	s.run.mu.Lock()
	gstats := s.run.groups[s.checkpointID]
	gstats.File, gstats.Position = p.Name, p.Pos
	s.run.groups[s.checkpointID] = gstats
	s.run.mu.Unlock()
	l := &BinlogListener{ctx: ctx, sink: s, last: time.Now()}
	defer func() {
		if !l.applyStart.IsZero() {
			s.pipe.end(apply, l.applyStart, 0, 0, errors.New("事务未提交"))
		}
	}()
	c.SetEventHandler(l)
	defer l.rollback()
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.Close() })
	defer func() {
		if stop() {
			c.Close()
		} else {
			<-done
		}
	}()
	if s.useGTID {
		set, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, g)
		if err != nil {
			return err
		}
		return c.StartFromGTID(set)
	}
	return c.RunFrom(p)
}

// consume 选择增量消息通道：Kafka 可用时自动走 Kafka，否则降级为直连 Binlog。
func (s *replicaTarget) consume(ctx context.Context) error {
	ks := s.run.svc.kafka
	if ks.Available() {
		s.pipe.mode = "kafka"
	}
	s.run.svc.pipelines.Store(s.pipe, s)
	defer s.run.svc.pipelines.Delete(s.pipe)
	if s.pipe.mode == "kafka" {
		return s.consumeKafka(ctx)
	}
	if ks.Configured() {
		s.run.svc.log(s.task, "warn", fmt.Sprintf("目标 %s: Kafka 不可用，降级为直连 Binlog 模式", s.id))
	}
	return s.consumeDirect(ctx)
}

func (s *replicaTarget) consumeDirect(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		start := time.Now()
		err := s.listen(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			err = fmt.Errorf("Binlog 连接意外结束")
		}
		if time.Since(start) > time.Minute {
			attempt = 0
		}
		if attempt >= 4 && !TemporaryConnectionError(err) {
			return fmt.Errorf("目标 %s 增量同步失败，保留已提交位点: %w", s.id, err)
		}
		s.run.mu.Lock()
		group := s.run.groups[s.checkpointID]
		group.Retry = attempt + 1
		s.run.groups[s.checkpointID] = group
		s.run.mu.Unlock()
		s.retryBI()
		s.run.svc.log(s.task, "error", fmt.Sprintf("目标 %s 从已提交事务重试 (第 %d 次): %v", s.id, attempt+1, err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second << min(attempt, 5)):
		}
	}
}
