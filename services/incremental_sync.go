package services

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"datatrace/models"
	"encoding/json"
	"fmt"
	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"sync"
	"time"
)

// Shared dependencies are immutable. All per-task state belongs to Start.
type IncrementalSync struct {
	pipelines      sync.Map // *pipelineMeter -> *replicaTarget, only while consuming
	live           sync.Map
	db             *gorm.DB
	eventBus       *EventBus
	statsSvc       *IncrementalStatsService
	fullSync       *FullSyncStarter
	tableStatusSvc *TaskTableStatusService
	kafka          *KafkaService
	metrics        *SyncMetrics
}

// SetMetrics 配置同步量统计器（可选）。
func (s *IncrementalSync) SetMetrics(metrics *SyncMetrics) {
	s.metrics = metrics
}

// NewIncrementalSync 创建增量同步总控。kafka 为可选增量消息存储，未配置/不可用时降级为直连 Binlog。
func NewIncrementalSync(db *gorm.DB, eventBus *EventBus, statsSvc *IncrementalStatsService, fullSync *FullSyncStarter, tableStatusSvc *TaskTableStatusService, kafka ...*KafkaService) *IncrementalSync {
	s := &IncrementalSync{
		db:             db,
		eventBus:       eventBus,
		statsSvc:       statsSvc,
		fullSync:       fullSync,
		tableStatusSvc: tableStatusSvc,
	}
	if len(kafka) > 0 {
		s.kafka = kafka[0]
	}
	return s
}

func (s *IncrementalSync) Start(ctx context.Context, id string, cfg *TaskConfig, dsn string, targets []TargetInfo) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if cfg.SyncConfig.SyncStructureOnly || cfg.SyncConfig.TableExistsStrategy == "structure_only" || cfg.SyncConfig.TableExistsStrategy == "append" {
		return fmt.Errorf("增量初始化要求完整基线，请使用 DROP、TRUNCATE 或 DELETE")
	}
	source, err := sql.Open("mysql", dsn)
	if err != nil {
		return err
	}
	defer source.Close()
	var format, image, uuid, gtid string
	if err = source.QueryRowContext(ctx, "SELECT @@binlog_format,@@binlog_row_image,@@server_uuid,@@gtid_mode").Scan(&format, &image, &uuid, &gtid); err != nil {
		return err
	}
	useGTID := cfg.SyncConfig.BinlogPositionMode == "gtid"
	if format != "ROW" || image != "FULL" || (useGTID && gtid != "ON") {
		return fmt.Errorf("源库要求 binlog_format=ROW、binlog_row_image=FULL，GTID 模式还需 gtid_mode=ON")
	}
	if err := validatePlan(ctx, source, cfg, targets); err != nil {
		return err
	}
	var task models.SyncTask
	if err = s.db.WithContext(ctx).First(&task, "id = ?", id).Error; err != nil {
		return err
	}
	version := planVersion(uuid, cfg, targets, useGTID)
	resume := task.FullSyncCompleted && task.CheckpointPlan != ""
	if resume && task.CheckpointPlan != version {
		return fmt.Errorf("源库或映射已变更，旧断点不适用，请先执行全量任务建立新基线")
	}
	run := &syncRun{sourceID: task.SourceID, svc: s, stats: IncrementalStats{TaskID: id}}
	var sinks []*replicaTarget
	var groups []checkpointGroup
	if resume && task.CheckpointGroups != "" {
		if err = json.Unmarshal([]byte(task.CheckpointGroups), &groups); err != nil {
			return err
		}
	}
	for _, target := range targets {
		parsed, err := driver.ParseDSN(target.DSN)
		if err != nil {
			return err
		}
		parsed.ClientFoundRows = true
		db, err := sql.Open("mysql", parsed.FormatDSN())
		if err != nil {
			return err
		}
		defer db.Close()
		var tid string
		if err = db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&tid); err != nil {
			return err
		}
		mappings := cfg.GetEffectiveMappings(target.ID)
		name := mappings[0].TargetDB
		mapper := mapperFor(cfg, target.ID)
		parts := groupsFor(groups, target.ID, name, version, mapper)
		for _, part := range parts {
			name := part.Database
			sub, err := part.subset(mapper)
			if err != nil {
				return err
			}
			cc, err := canalConfig(dsn, sub)
			if err != nil {
				return err
			}
			t := &replicaTarget{task: id, id: target.ID, table: qualified(name, checkpointTable), db: db, config: cc, version: part.Version, database: name, checkpointID: part.Key, mapper: sub, run: run, skip: cfg.SyncConfig.ErrorStrategy == "skip", useGTID: useGTID, sameServer: tid == uuid}
			if resume {
				for _, r := range sub.routes {
					var engine string
					if err = db.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", r.db, r.table).Scan(&engine); err != nil || engine != "InnoDB" {
						return fmt.Errorf("断点对应的目标表 %s.%s 不存在或不是 InnoDB", r.db, r.table)
					}
				}
				p, savedGTID, loadErr := t.load(ctx)
				if loadErr != nil {
					return fmt.Errorf("目标 %s 无有效断点，拒绝覆盖目标: %w", target.Name, loadErr)
				}
				if err = checkBinlog(ctx, source, p, savedGTID, useGTID); err != nil {
					return fmt.Errorf("目标 %s 无法续传: %w", target.Name, err)
				}
			} else {
				if err = NewMySQLWriter(db).CreateDatabase(ctx, name); err != nil {
					return err
				}
			}
			// 兼容旧断点表：补充 Kafka 消费位点列
			if err = ensureCheckpoint(ctx, db, name, t.table); err != nil {
				return err
			}
			var engine string
			if err = db.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", name, checkpointTable).Scan(&engine); err != nil || engine != "InnoDB" {
				return fmt.Errorf("无法确认目标断点表使用 InnoDB")
			}
			if err = s.metrics.analytics().prepare(ctx, db, target.ID, name); err != nil {
				return fmt.Errorf("初始化 BI 事务表失败: %w", err)
			}
			sinks = append(sinks, t)
		}
		if len(mapper.routes) != 0 {
			return fmt.Errorf("增量分组缺少表映射")
		}
	}
	if !resume {
		snap, err := openFullSnapshot(ctx, source, cfg.GetEffectiveMappings(targets[0].ID), true, cfg.Runtime.Workers)
		if err != nil {
			return err
		}
		func() { defer snap.close(); err = s.fullSync.runFull(ctx, id, dsn, targets, snap) }()
		if err != nil {
			return err
		}
		if err = checkBinlog(ctx, source, snap.pos, snap.gtid, useGTID); err != nil {
			return err
		}
		for _, t := range sinks {
			tx, err := t.db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			if err = t.saveBaseline(ctx, tx, snap.pos, snap.gtid); err != nil {
				tx.Rollback()
				return err
			}
			if err = tx.Commit(); err != nil {
				return err
			}
		}
		if err = s.db.WithContext(ctx).Model(&task).Updates(map[string]any{"checkpoint_groups": "", "checkpoint_plan": version, "full_sync_completed": true, "snapshot_binlog_file": snap.pos.Name, "snapshot_binlog_pos": snap.pos.Pos}).Error; err != nil {
			return err
		}
		s.log(id, "incremental", "全量校验完成，已建立各目标事务断点")
	} else {
		s.restoreProgress(id, cfg, targets)
		for _, step := range []string{"initialize", "create_structure", "sync_data"} {
			s.fullSync.publishStep(id, step, "skipped")
		}
		s.log(id, "incremental", "从各目标已提交位点继续同步，跳过全量初始化")
	}
	if err = s.db.WithContext(ctx).Model(&task).Updates(map[string]any{"current_step": "incremental", "incremental_events_total": 0, "incremental_events_applied": 0}).Error; err != nil {
		return err
	}
	s.fullSync.publishStep(id, "incremental", "running")
	s.eventBus.Publish("task.detail", map[string]any{"task_id": id, "current_step": "incremental", "status": "running", "is_running": true})
	live := &liveTask{ctx: ctx, cancel: cancel, run: run, source: source, dsn: dsn, uuid: uuid, cfg: cfg, targets: targets, version: version}
	for _, t := range sinks {
		live.launch(t)
	}
	s.live.Store(id, live)
	defer s.live.Delete(id)
	statsDone := make(chan struct{})
	go func() {
		defer close(statsDone)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				final, closeCtx := context.WithTimeout(context.Background(), 3*time.Second)
				run.flush(final)
				closeCtx()
				return
			case <-tick.C:
				run.flush(ctx)
			}
		}
	}()
	<-ctx.Done()
	live.mu.Lock()
	for _, worker := range live.workers {
		worker.stop()
	}
	for _, worker := range live.workers {
		<-worker.done
	}
	for _, worker := range live.workers {
		worker.sink.db.Close()
	}
	live.mu.Unlock()
	cancel()
	<-statsDone
	final, finish := context.WithTimeout(context.Background(), 3*time.Second)
	run.flush(final)
	finish()
	if err := live.failure; err != nil {
		s.fullSync.publishStep(id, "incremental", "failed")
		return err
	}
	s.fullSync.publishStep(id, "incremental", "stopped")
	return ctx.Err()
}
func (s *IncrementalSync) log(taskID, category, message string) {
	s.eventBus.Publish("task.log", map[string]interface{}{
		"task_id": taskID, "category": category, "message": message,
	})
}

func planVersion(uuid string, cfg *TaskConfig, targets []TargetInfo, useGTID bool) string {
	// Ignore wizard expansion flags and other presentation-only properties.
	type binding struct {
		Target, Source, Database, Table string
		Fields                          []string
	}
	var routes []binding
	for _, target := range targets {
		for _, m := range cfg.GetEffectiveMappings(target.ID) {
			for _, t := range m.Tables {
				routes = append(routes, binding{target.ID, TableKey(m.SourceDB, t.SourceTable), m.TargetDB, t.TargetTable, t.Columns})
			}
		}
	}
	plan, err := json.Marshal([]any{uuid, routes, useGTID})
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(plan))
}

const checkpointSchema = " (task_id varchar(64),target_id varchar(64),plan char(64) NOT NULL,bin_file varchar(255) NOT NULL,bin_pos bigint unsigned NOT NULL,gtid longtext NOT NULL,kafka_offset bigint NOT NULL DEFAULT 0,PRIMARY KEY(task_id,target_id)) ENGINE=InnoDB"

// ensureCheckpoint 创建断点表，并为旧版本表补齐 Kafka 消费位点列。
func ensureCheckpoint(ctx context.Context, db *sql.DB, schema, table string) error {
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+table+checkpointSchema); err != nil {
		return err
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME='kafka_offset'", schema, checkpointTable).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		if _, err := db.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN kafka_offset bigint NOT NULL DEFAULT 0"); err != nil {
			// 并发升级时可能已被其他进程补齐
			var code uint16
			if me, ok := err.(*driver.MySQLError); ok {
				code = me.Number
			}
			if code != 1060 {
				return err
			}
		}
	}
	return nil
}

func (s *IncrementalSync) restoreProgress(id string, cfg *TaskConfig, targets []TargetInfo) {
	pm := s.fullSync.progressMgr
	pm.InitProgress(id, nil)
	if s.tableStatusSvc != nil {
		if err := s.tableStatusSvc.ClearTaskTables(id); err != nil {
			s.log(id, "warn", err.Error())
		}
	}
	for _, t := range targets {
		routes := mapperFor(cfg, t.ID).routes
		keys := make([]string, 0, len(routes))
		for k := range routes {
			keys = append(keys, k)
		}
		pm.InitTargetProgress(id, t.ID, t.Name, keys)
		for k, r := range routes {
			pm.CompleteTargetTable(id, t.ID, k)
			s.fullSync.publishTableStatus(id, statusKey(t.ID, r.db, r.table), k, "completed")
		}
		pm.CompleteTarget(id, t.ID)
	}
}
