package services

import (
	"context"
	"database/sql"
	"datatrace/common"
	"datatrace/models"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"time"

	"gorm.io/gorm"
)

// TargetInfo 目标数据源信息
type TargetInfo struct {
	ID   string // DataSource ID
	DSN  string
	Name string
}

// FullSyncStarter 全量同步编排器
type FullSyncStarter struct {
	db             *gorm.DB
	engine         *SyncEngine
	progressMgr    *TaskProgressManager
	eventBus       *EventBus
	tableStatusSvc *TaskTableStatusService
}

// NewFullSyncStarter 创建全量同步编排器
func NewFullSyncStarter(db *gorm.DB, engine *SyncEngine, progressMgr *TaskProgressManager, eventBus *EventBus, tableStatusSvc *TaskTableStatusService) *FullSyncStarter {
	return &FullSyncStarter{
		db:             db,
		engine:         engine,
		progressMgr:    progressMgr,
		eventBus:       eventBus,
		tableStatusSvc: tableStatusSvc,
	}
}

// StartFullSync 启动全量同步（多目标并行）
func (s *FullSyncStarter) StartFullSync(ctx context.Context, taskID string, sourceDSN string, targets []TargetInfo) error {
	return s.runFull(ctx, taskID, sourceDSN, targets, nil)
}
func (s *FullSyncStarter) runFull(ctx context.Context, taskID, sourceDSN string, targets []TargetInfo, snap *readSnapshot) (runErr error) {
	incremental := snap != nil
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if runErr != nil {
			s.progressMgr.FailTask(taskID)
			s.publishStep(taskID, "completed", "failed")
		}
	}()
	// 初始化步骤状态
	s.publishStep(taskID, "initialize", "running")
	s.publishStep(taskID, "create_structure", "pending")
	s.publishStep(taskID, "sync_data", "pending")
	s.publishStep(taskID, "completed", "pending")
	s.publishLog(taskID, "sync_start", fmt.Sprintf("开始启动任务，共 %d 个目标", len(targets)))

	// 加载任务配置
	var task SyncTaskModel
	if err := s.db.First(&task, "id = ?", taskID).Error; err != nil {
		common.LogError("【全量同步】任务 %s 不存在: %v", taskID, err)
		return fmt.Errorf("任务不存在: %w", err)
	}

	var config TaskConfig
	if err := json.Unmarshal([]byte(task.Config), &config); err != nil {
		common.LogError("【全量同步】任务 %s 配置解析失败: %v", taskID, err)
		return fmt.Errorf("配置解析失败: %w", err)
	}

	// 自动计算并发数（I/O 密集型，取 CPU 核心数）
	workers := config.Runtime.Workers
	if workers <= 0 {
		workers = min(8, max(2, runtime.NumCPU()))
	}
	workers = min(workers, 32)

	tableExistsStrategy := config.SyncConfig.TableExistsStrategy
	if config.SyncConfig.DirectDrop {
		if tableExistsStrategy != "drop" || config.SyncConfig.ErrorStrategy == "skip" || config.SyncConfig.SyncStructureOnly {
			return fmt.Errorf("直接重建需要 drop、遇错停止且同步数据")
		}
		s.publishLog(taskID, "sync_start", "直接删除映射目标表并重建，分批提交至正式表，失败后已提交数据可见")
	}
	if tableExistsStrategy == "" {
		tableExistsStrategy = "truncate"
	}
	strategyText := map[string]string{"drop": "删除重建", "truncate": "清空重建", "delete": "逐行删除", "append": "追加写入", "structure_only": "仅结构"}[tableExistsStrategy]

	s.publishLog(taskID, "sync_start", fmt.Sprintf("同步模式：全量同步 | 并发数：%d（自动） | 批次：动态 | 表策略：%s", workers, strategyText))
	s.publishLog(taskID, "sync_start", fmt.Sprintf("任务：%s | 目标数：%d 个", task.Name, len(targets)))

	// 收集每个目标的库表映射（支持多目标独立映射）
	targetMappings := make(map[string][]DatabaseMapping) // targetID -> mappings
	srcTablesByDB := make(map[string][]string)           // sourceDB -> [sourceTable…] 用于按库分组查外键
	seenSrcTbl := make(map[string]bool)                  // 去重用，key 为 sourceDB.sourceTable
	totalTables := 0

	for _, target := range targets {
		mappings := config.GetEffectiveMappings(target.ID)
		targetMappings[target.ID] = mappings
		for _, db := range mappings {
			totalTables += len(db.Tables)
			for _, tbl := range db.Tables {
				k := TableKey(db.SourceDB, tbl.SourceTable)
				if seenSrcTbl[k] {
					continue
				}
				seenSrcTbl[k] = true
				srcTablesByDB[db.SourceDB] = append(srcTablesByDB[db.SourceDB], tbl.SourceTable)
			}
		}
	}
	s.publishLog(taskID, "sync_start", fmt.Sprintf("共同步 %d 张表", totalTables))

	// 连接源库
	sourceDB, err := sql.Open("mysql", sourceDSN)
	if err != nil {
		common.LogError("【全量同步】连接源库失败: %v", err)
		return fmt.Errorf("连接源库失败: %w", err)
	}
	defer sourceDB.Close()

	pingCtx, pingCancel := context.WithTimeout(ctx, 10*time.Second)
	defer pingCancel()
	if err := sourceDB.PingContext(pingCtx); err != nil {
		common.LogError("【全量同步】❌ 源库 Ping 失败: %v", err)
		return fmt.Errorf("源库连接失败: %w", err)
	}
	s.publishLog(taskID, "initialize", "源库连接成功")

	// 初始化完成

	reader := NewMySQLReader(sourceDB)

	// 构建所有源的 tableKey 集合（用于进度初始化和 FK 分析）
	var allTableKeys []string
	seenKeys := make(map[string]bool)
	for _, mappings := range targetMappings {
		for _, db := range mappings {
			for _, tbl := range db.Tables {
				key := TableKey(db.SourceDB, tbl.SourceTable)
				if !seenKeys[key] {
					seenKeys[key] = true
					allTableKeys = append(allTableKeys, key)
				}
			}
		}
	}

	if len(allTableKeys) == 0 {
		return fmt.Errorf("没有选择同步表")
	}
	if err := validatePlan(ctx, sourceDB, &config, targets); err != nil {
		s.publishStep(taskID, "initialize", "failed")
		return err
	}
	s.publishStep(taskID, "initialize", "completed")
	s.publishStep(taskID, "create_structure", "running")
	s.progressMgr.InitProgress(taskID, allTableKeys)
	keys := func(id string) []string {
		var out []string
		for _, m := range targetMappings[id] {
			for _, t := range m.Tables {
				out = append(out, TableKey(m.SourceDB, t.SourceTable))
			}
		}
		return out
	}
	for _, t := range targets {
		s.progressMgr.InitTargetProgress(taskID, t.ID, t.Name, keys(t.ID))
	}
	// 初始化表状态到进程内缓存（合并所有目标的表）
	if s.tableStatusSvc != nil {
		var tableInfos []TableStatusInfo
		for id, mappings := range targetMappings {
			for _, db := range mappings {
				for _, tbl := range db.Tables {
					tableInfos = append(tableInfos, TableStatusInfo{
						SourceTable: tbl.SourceTable,
						TargetTable: statusKey(id, db.TargetDB, tbl.TargetTable),
					})
				}
			}
		}
		if err := s.tableStatusSvc.InitTaskTables(taskID, tableInfos); err != nil {
			common.LogError("[FullSync] 初始化表状态失败: %v", err)
		}
	}

	// 仅同步结构模式
	if config.SyncConfig.SyncStructureOnly || tableExistsStrategy == "structure_only" {
		config.SyncConfig.TableExistsStrategy = "structure_only"
		for _, t := range targets {
			if err := s.initTargetStructure(ctx, taskID, t, &config, sourceDSN, nil); err != nil {
				s.progressMgr.FailTarget(taskID, t.ID)
				s.publishStep(taskID, "create_structure", "failed")
				return err
			}
			for _, m := range targetMappings[t.ID] {
				for _, tbl := range m.Tables {
					s.progressMgr.CompleteTargetTable(taskID, t.ID, TableKey(m.SourceDB, tbl.SourceTable))
					s.publishTableStatus(taskID, statusKey(t.ID, m.TargetDB, tbl.TargetTable), tbl.SourceTable, "completed")
				}
			}
			s.progressMgr.CompleteTarget(taskID, t.ID)
		}
		s.progressMgr.CompleteTask(taskID)
		s.publishStep(taskID, "create_structure", "completed")
		s.publishStep(taskID, "sync_data", "skipped")
		s.publishStep(taskID, "completed", "completed")
		return nil
	}
	if snap == nil {
		snap, err = openFullSnapshot(ctx, sourceDB, targetMappings[targets[0].ID], false, workers)
		if err != nil {
			return err
		}
		defer snap.close()
	}
	if snap.note != "" {
		s.publishLog(taskID, "sync_start", snap.note)
	}
	s.publishLog(taskID, "sync_start", fmt.Sprintf("一致性快照连接数 %d", len(snap.all)))
	// Step 2: 外键拓扑排序（按源库分组查外键，合并后使用 sourceDB.sourceTable 复合 key）
	s.publishLog(taskID, "create_structure", "Step 2: 分析表依赖关系")
	var allFKKeys []ForeignKeyInfo
	var allSrcKeys []string
	for srcDB, tbls := range srcTablesByDB {
		fks, err := reader.GetForeignKeys(ctx, srcDB, tbls)
		if err != nil {
			return fmt.Errorf("读取源库 %s 外键失败: %w", srcDB, err)
		}
		for _, fk := range fks {
			// MySQL InnoDB 外键限同库，父子表都属于 srcDB
			allFKKeys = append(allFKKeys, ForeignKeyInfo{
				ChildTable:  TableKey(srcDB, fk.ChildTable),
				ParentTable: TableKey(srcDB, fk.ParentTable),
			})
		}
		for _, t := range tbls {
			allSrcKeys = append(allSrcKeys, TableKey(srcDB, t))
		}
	}
	topo := AnalyzeForeignKeys(allSrcKeys, allFKKeys)
	if len(topo.Cycles) > 0 {
		return fmt.Errorf("存在循环外键，未修改目标: %v", topo.Cycles)
	}
	stages := map[string]fullStages{}
	for _, t := range targets {
		if config.SyncConfig.TableExistsStrategy == "drop" && !config.SyncConfig.DirectDrop && config.SyncConfig.ErrorStrategy != "skip" {
			stages[t.ID] = fullStages{}
			defer stages[t.ID].cleanup(t.DSN)
		}
		if err := s.initTargetStructure(ctx, taskID, t, &config, sourceDSN, stages[t.ID]); err != nil {
			s.progressMgr.FailTarget(taskID, t.ID)
			s.publishStep(taskID, "create_structure", "failed")
			return fmt.Errorf("初始化目标 %s: %w", t.Name, err)
		}
	}
	// 步骤：创建库表完成，开始同步数据
	s.publishStep(taskID, "create_structure", "completed")
	s.publishStep(taskID, "sync_data", "running")

	// Step 4: 并行同步每个目标
	var wg sync.WaitGroup
	errCh := make(chan error, len(targets))

	for _, target := range targets {
		wg.Add(1)
		go func(t TargetInfo) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					common.LogError("【全量同步】❌ 目标 %s 同步异常: %v", t.Name, r)
					errCh <- fmt.Errorf("目标 %s 同步异常: %v", t.Name, r)
				}
			}()

			if err := s.syncOneTarget(ctx, taskID, t, sourceDSN, &config, topo, snap, stages[t.ID]); err != nil {
				common.LogError("【全量同步】❌ 目标 %s 同步失败: %v", t.Name, err)
				s.progressMgr.FailTarget(taskID, t.ID)
				errCh <- err
				if config.SyncConfig.ErrorStrategy != "skip" {
					cancel()
				}
			}
		}(target)
	}

	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		s.publishLog(taskID, "validate", fmt.Sprintf("全量同步完成，%d 个目标失败", len(errs)))
		s.publishStep(taskID, "sync_data", "failed")
		return fmt.Errorf("部分目标同步失败: %v", errs[0])
	}

	if !incremental {
		s.progressMgr.CompleteTask(taskID)
	}
	s.publishLog(taskID, "validate", fmt.Sprintf("全量同步完成，共同步 %d 个目标，%d 张表", len(targets), totalTables))
	s.publishStep(taskID, "sync_data", "completed")
	if !incremental {
		s.publishStep(taskID, "completed", "completed")
	}
	return nil
}

// syncOneTarget 同步到单个目标（使用每目标独立映射）
func (s *FullSyncStarter) syncOneTarget(ctx context.Context, taskID string, target TargetInfo, sourceDSN string, config *TaskConfig, topo *TopologyResult, snap *readSnapshot, stages fullStages) error {
	// 获取此目标的独立库表映射
	mappings := config.GetEffectiveMappings(target.ID)

	// 连接目标库
	targetDB, err := sql.Open("mysql", target.DSN)
	if err != nil {
		return fmt.Errorf("连接目标库 %s 失败: %w", target.Name, err)
	}
	defer targetDB.Close()

	sourceDB2, err := sql.Open("mysql", sourceDSN)
	if err != nil {
		return fmt.Errorf("重新打开源库连接失败: %w", err)
	}
	defer sourceDB2.Close()
	reader := NewMySQLReader(sourceDB2)
	reader.snapshot = snap
	writer := NewMySQLWriter(targetDB)
	writer.stages = stages
	writer.directDrop = config.SyncConfig.DirectDrop
	if writer.directDrop && config.SyncConfig.LoadData {
		if err := targetDB.QueryRowContext(ctx, "SELECT @@local_infile").Scan(&writer.loadData); err != nil {
			return err
		}
		if !writer.loadData {
			s.publishLog(taskID, "sync_data", "目标未开启 local_infile，使用预编译 INSERT")
		}
	}
	if b := s.engine.metrics.analytics(); b != nil && len(mappings) > 0 {
		writer.biDatabase = mappings[0].TargetDB
		if err := b.db.WithContext(ctx).Table("sync_tasks").Where("id=?", taskID).Pluck("source_id", &writer.biSourceID).Error; err != nil {
			return err
		}
		if err := b.prepare(ctx, targetDB, target.ID, writer.biDatabase); err != nil {
			return err
		}
	}
	writer.skip = config.SyncConfig.ErrorStrategy == "skip"
	writer.appendMode = config.SyncConfig.TableExistsStrategy == "append"

	// 构建此目标的 syncTasks（每目标独立的库表映射）
	var syncTasks []TableSyncTask
	for _, db := range mappings {
		s.publishLog(taskID, "sync_data", fmt.Sprintf("目标 %s: %s -> %s, tables=%d", target.Name, db.SourceDB, db.TargetDB, len(db.Tables)))
		for _, tbl := range db.Tables {
			syncTasks = append(syncTasks, TableSyncTask{
				SourceDB:    db.SourceDB,
				SourceTable: tbl.SourceTable,
				TargetDB:    db.TargetDB,
				TargetTable: tbl.TargetTable,
				Fields:      tbl.Columns,
				BatchSize:   config.Runtime.BatchSize, // 由 SyncEngine 动态计算
			})
		}
	}

	// ─── 第三步：同步数据 ───
	s.publishLog(taskID, "sync_data", fmt.Sprintf("━━ 目标 %s: 开始同步数据 ━━", target.Name))

	var allResults []SyncTableResult

	// 同步独立表（并发）
	if len(topo.IndependentTables) > 0 {
		workers := config.Runtime.Workers
		if workers <= 0 {
			workers = min(8, max(2, runtime.NumCPU()))
		}
		workers = min(workers, 32)
		independentSet := make(map[string]bool, len(topo.IndependentTables))
		for _, k := range topo.IndependentTables {
			independentSet[k] = true
		}
		var independentTasks []TableSyncTask
		for _, t := range syncTasks {
			if independentSet[TableKey(t.SourceDB, t.SourceTable)] {
				independentTasks = append(independentTasks, t)
			}
		}
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		results := s.engine.SyncTablesParallelForTarget(child, reader, writer, independentTasks, workers, taskID, target.ID, config.SyncConfig.TableTimeoutMinutes, s.publishLog, func(id, table, src, status string) {
			if status == "failed" && !writer.skip {
				cancel()
			}
			s.publishTableStatus(id, table, src, status)
		})
		allResults = append(allResults, results...)
		if child.Err() != nil {
			for _, r := range results {
				if r.Error != nil {
					return r.Error
				}
			}
			return child.Err()
		}
	}

	// 同步有外键依赖的表（按拓扑序串行）
	if len(topo.OrderedTables) > 0 {
		// 构建 tableKey -> TableSyncTask 映射（注意可能多个 syncTask 映射至同一 tableKey当前模型下不会）
		key2task := make(map[string]TableSyncTask, len(syncTasks))
		for _, t := range syncTasks {
			key2task[TableKey(t.SourceDB, t.SourceTable)] = t
		}
		for _, orderedKey := range topo.OrderedTables {
			t, ok := key2task[orderedKey]
			if !ok {
				continue
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			r := s.engine.SyncTableForTarget(ctx, reader, writer,
				t.SourceDB, t.SourceTable, t.TargetDB, t.TargetTable,
				t.Fields, t.BatchSize, taskID, target.ID, config.SyncConfig.TableTimeoutMinutes, s.publishLog, func(id, table, src, status string) {
					s.publishTableStatus(id, statusKey(target.ID, t.TargetDB, table), src, status)
				})
			if r != nil {
				if r.Error != nil && !writer.skip {
					return r.Error
				}
				allResults = append(allResults, *r)
			}
		}
	}

	// 汇总失败统计
	if len(allResults) != len(syncTasks) {
		return fmt.Errorf("同步表数量不匹配")
	}
	var failedCount int
	for _, r := range allResults {
		if r.Error != nil {
			failedCount++
		}
	}
	if failedCount > 0 {
		s.publishLog(taskID, "sync_data", fmt.Sprintf("⚠️ 目标 %s: %d/%d 张表同步失败", target.Name, failedCount, len(allResults)))
		s.progressMgr.FailTarget(taskID, target.ID)
		return fmt.Errorf("目标 %s 有 %d 张表同步失败", target.Name, failedCount)
	}

	s.progressMgr.CompleteTarget(taskID, target.ID)
	return nil
}

// initTargetStructure 仅初始化目标库结构
func (s *FullSyncStarter) initTargetStructure(ctx context.Context, taskID string, target TargetInfo, config *TaskConfig, sourceDSN string, stages fullStages) error {
	targetDBConn, err := sql.Open("mysql", target.DSN)
	if err != nil {
		common.LogError("[FullSync] 连接目标 %s 失败: %v", target.Name, err)
		return err
	}
	defer targetDBConn.Close()

	sourceDB2, err := sql.Open("mysql", sourceDSN)
	if err != nil {
		common.LogError("[FullSync] 重新打开源库连接失败: %v", err)
		return err
	}
	defer sourceDB2.Close()
	reader := NewMySQLReader(sourceDB2)
	writer := NewMySQLWriter(targetDBConn)
	writer.stages = stages
	initializer := NewSyncInitializer(reader, writer)
	initializer.SetPublishFn(s.publishLog)
	mappings := config.GetEffectiveMappings(target.ID)
	return initializer.InitAllTargets(ctx, config, mappings, target.DSN, taskID)
}

func (s *FullSyncStarter) publishLog(taskID, category, message string) {
	s.eventBus.Publish("task.log", map[string]interface{}{
		"task_id":  taskID,
		"category": category,
		"message":  message,
	})
}

// publishTableStatus 更新表状态到缓存并发布 SSE 事件
func (s *FullSyncStarter) publishTableStatus(taskID, targetTable, sourceTable, status string) {
	if s.tableStatusSvc != nil {
		s.tableStatusSvc.UpdateTableStatus(taskID, targetTable, sourceTable, status)
	}
}

// publishStep 更新步骤状态
func (s *FullSyncStarter) publishStep(taskID, step, status string) {
	if s.tableStatusSvc != nil {
		s.tableStatusSvc.UpdateStep(taskID, step, status)
	}
}

// SyncTaskModel 内部使用的任务模型别名（避免循环导入）
type SyncTaskModel = models.SyncTask
