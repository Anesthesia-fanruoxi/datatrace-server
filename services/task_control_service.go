package services

import (
	"context"
	"database/sql"
	"datatrace/models"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"database/sql/driver"
	"errors"
	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"io"
	"net"
)

// TaskControlService 任务启停控制
type TaskControlService struct {
	db             *gorm.DB
	taskSvc        *TaskService
	credSvc        *CredentialService
	dsSvc          *DataSourceService
	execMgr        *TaskExecutionManager
	syncStarter    *FullSyncStarter
	incrSync       *IncrementalSync
	eventBus       *EventBus
	logSvc         *SystemLogs
	tableStatusSvc *TaskTableStatusService
}

// NewTaskControlService 创建任务控制服务
func NewTaskControlService(
	db *gorm.DB,
	taskSvc *TaskService,
	credSvc *CredentialService,
	dsSvc *DataSourceService,
	execMgr *TaskExecutionManager,
	syncStarter *FullSyncStarter,
	incrSync *IncrementalSync,
	eventBus *EventBus,
	logSvc *SystemLogs,
	tableStatusSvc *TaskTableStatusService,
) *TaskControlService {
	ctl := &TaskControlService{
		db:             db,
		taskSvc:        taskSvc,
		credSvc:        credSvc,
		dsSvc:          dsSvc,
		execMgr:        execMgr,
		syncStarter:    syncStarter,
		incrSync:       incrSync,
		eventBus:       eventBus,
		logSvc:         logSvc,
		tableStatusSvc: tableStatusSvc,
	}
	if taskSvc != nil && incrSync != nil {
		taskSvc.online = ctl.updateLive
	}
	return ctl
}

// Start 启动任务
func (s *TaskControlService) Start(taskID string) error {
	return s.start(taskID, false)
}
func (s *TaskControlService) start(taskID string, recovery bool) error {
	if s.execMgr.IsRunning(taskID) {
		return fmt.Errorf("任务已在运行中")
	}

	task, err := s.taskSvc.GetByID(taskID)
	if err != nil {
		return fmt.Errorf("任务不存在: %w", err)
	}

	paused := recovery && task.Status == "paused"
	if recovery && (!task.IsRunning || (!paused && task.Status != "running")) {
		return nil
	}
	// 获取源 DSN
	sourceDSN, err := s.buildDSN(task.SourceID)
	if err != nil {
		return fmt.Errorf("获取源库连接失败: %w", err)
	}

	// 解析配置获取目标 ID（优先用 config.Targets，兼容旧数据用 task.TargetID）
	var config TaskConfig
	if task.Config != "" && task.Config != "{}" {
		if err := json.Unmarshal([]byte(task.Config), &config); err != nil {
			return err
		}
	}
	targetIDs := config.GetTargetIDs()
	if len(targetIDs) == 0 && task.TargetID != "" {
		targetIDs = []string{task.TargetID}
	}
	if len(targetIDs) == 0 {
		return fmt.Errorf("未配置目标数据源")
	}

	// 构建所有目标 DSN
	var targets []TargetInfo
	for _, tid := range targetIDs {
		info, err := s.buildTargetInfo(tid)
		if err != nil {
			return fmt.Errorf("获取目标库 %s 连接失败: %w", tid, err)
		}
		targets = append(targets, info)
	}

	if recovery {
		if config.SyncConfig.TableExistsStrategy == "append" {
			return fmt.Errorf("追加模式中断后需人工核对已写入数据，已禁止自动重跑")
		}
		if task.SyncMode != "full" && (task.CurrentStep == "incremental" || task.CurrentStep == "recovering_incremental" || task.FullSyncCompleted || task.CheckpointPlan != "" || task.CheckpointGroups != "") && (!task.FullSyncCompleted || task.CheckpointPlan == "") {
			return fmt.Errorf("增量断点元数据不完整，已禁止自动重建目标")
		}
	}
	ctx, err := s.execMgr.Register(taskID)
	if err != nil {
		return err
	}
	s.logSvc.Bind(taskID, task.SourceID)
	gate := ctx.Value(gateKey{}).(*pauseGate)
	gate.mu.Lock()
	defer gate.mu.Unlock()
	step := "initialize"
	if recovery {
		step = "recovering"
		if task.SyncMode != "full" && task.FullSyncCompleted {
			step = "recovering_incremental"
		}
	}
	if paused {
		gate.paused = make(chan struct{})
	} else if err := s.state(taskID, "running", step, true); err != nil {
		s.logSvc.Unbind(taskID)
		s.execMgr.Unregister(taskID)
		return err
	}
	if config.SyncConfig.ErrorStrategy == "skip" {
		s.syncStarter.publishLog(taskID, "warn", "跳过策略已开启，增量数据冲突会跳过整个事务")
	}
	s.syncStarter.progressMgr.RemoveProgress(taskID)
	if s.tableStatusSvc != nil {
		s.tableStatusSvc.ClearSteps(taskID)
		s.tableStatusSvc.ClearTaskTables(taskID)
	}
	go func() {
		var runErr error
		defer func() {
			if r := recover(); r != nil {
				s.logSvc.Emit(SystemLog{Kind: "task", Task: taskID, Level: "error", Category: "panic", Message: "同步任务异常", Stack: Stack()})
				runErr = fmt.Errorf("任务异常")
			}
			// Serialize terminal transitions with pause/resume.
			gate := ctx.Value(gateKey{}).(*pauseGate)
			gate.mu.Lock()
			defer gate.mu.Unlock()
			defer s.execMgr.Unregister(taskID)
			defer s.logSvc.Unbind(taskID)
			status, step := "completed", "completed"
			if ctx.Err() != nil {
				// A process shutdown must leave the durable running intent intact so
				// the next process can resume from the persisted checkpoint. A user
				// stop has already been persisted as stopped and must stay stopped.
				if context.Cause(ctx) == ErrAppShutdown {
					return
				}
				s.syncStarter.progressMgr.setStatus(taskID, "stopped")
				return
			} else if runErr != nil {
				status, step = "failed", ""
				if s.incrSync != nil {
					if b := s.incrSync.metrics.analytics(); b != nil {
						b.failure(BIDim{TaskID: taskID, SourceID: task.SourceID, TargetID: task.TargetID, Phase: task.CurrentStep}, false)
					}
				}
				s.syncStarter.publishLog(taskID, "error", runErr.Error())
			}
			if err := s.state(taskID, status, step, false); err != nil {
				log.Printf("任务 %s 更新状态失败: %v", taskID, err)
			}
			s.syncStarter.progressMgr.setStatus(taskID, status)
		}()
		if runErr = waitForResume(ctx); runErr != nil {
			return
		}
		if recovery {
			s.syncStarter.publishLog(taskID, "info", "服务启动后正在恢复任务")
			if runErr = waitForMySQLDependencies(ctx, sourceDSN, targets); runErr != nil {
				return
			}
			if task.SyncMode == "full" || !task.FullSyncCompleted {
				gate.mu.Lock()
				if ctx.Err() == nil && gate.paused == nil {
					runErr = s.state(taskID, "running", "initialize", true)
				}
				gate.mu.Unlock()
				if runErr != nil {
					return
				}
				s.syncStarter.publishLog(taskID, "warn", "全量快照已中断，按原策略重新建立基线")
			}
			if runErr = waitForResume(ctx); runErr != nil {
				return
			}
		}
		switch task.SyncMode {
		case "full":
			if runErr = s.db.WithContext(ctx).Model(task).Updates(map[string]any{"checkpoint_plan": "", "full_sync_completed": false}).Error; runErr == nil {
				runErr = s.syncStarter.StartFullSync(ctx, taskID, sourceDSN, targets)
			}
		case "incremental", "full_incremental":
			runErr = s.startIncremental(ctx, task, taskID, sourceDSN, targets)
		default:
			runErr = fmt.Errorf("不支持的同步模式: %s", task.SyncMode)
		}
	}()
	return nil
}

func TemporaryConnectionError(err error) bool {
	var n net.Error
	var m *mysqlDriver.MySQLError
	if errors.As(err, &m) {
		switch m.Number {
		case 1040, 1053, 1203, 2002, 2003, 2013, 3032:
			return true
		}
		return false
	}
	return errors.As(err, &n) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysqlDriver.ErrInvalidConn)
}

func waitForMySQLDependencies(ctx context.Context, sourceDSN string, targets []TargetInfo) error {
	dsns := []string{sourceDSN}
	for _, target := range targets {
		dsns = append(dsns, target.DSN)
	}
	backoff := time.Second
	for {
		allReady := true
		for _, dsn := range dsns {
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			db, err := sql.Open("mysql", dsn)
			if err == nil {
				err = db.PingContext(pingCtx)
			}
			cancel()
			if db != nil {
				_ = db.Close()
			}
			if err != nil {
				if !TemporaryConnectionError(err) {
					return fmt.Errorf("恢复连接失败: %w", err)
				}
				allReady = false
				break
			}
		}
		if allReady {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(30*time.Second, backoff*2)
	}
}
func (s *TaskControlService) state(id, status, step string, active bool) error {
	fields := map[string]any{"is_running": active, "status": status, "current_step": step}
	if err := s.db.Model(&models.SyncTask{}).Where("id = ?", id).Updates(fields).Error; err != nil {
		return err
	}
	level := "info"
	if status == "failed" {
		level = "error"
	}
	s.logSvc.Emit(SystemLog{Kind: "task", Category: "state", Level: level, Task: id, Message: "任务状态 · " + status + " " + step})
	fields["task_id"] = id
	s.eventBus.Publish("task.detail", fields)
	return nil
}
func (s *TaskControlService) Stop(id string) error {
	return s.execMgr.stop(id, func() error { return s.state(id, "stopped", "", false) })
}

// 在开放 HTTP 之前登记任务，依赖探测和同步在各自的工作协程中进行。
func (s *TaskControlService) RecoverRunningTasks() error {
	var ids []string
	if err := s.db.Model(&models.SyncTask{}).Where("is_running = ? AND status IN ?", true, []string{"running", "paused"}).Pluck("id", &ids).Error; err != nil {
		return err
	}
	for _, id := range ids {
		if s.execMgr.IsRunning(id) {
			continue
		}
		if err := s.start(id, true); err != nil {
			if TemporaryConnectionError(err) || errors.Is(err, ErrAppShutdown) {
				return err
			}
			s.syncStarter.publishLog(id, "error", "自动恢复失败："+err.Error())
			if err := s.state(id, "failed", "", false); err != nil {
				return err
			}
		}
	}
	return nil
}
func (s *TaskControlService) changePause(id string, pause bool) error {
	task, err := s.taskSvc.GetByID(id)
	if err != nil {
		return err
	}
	if task.SyncMode != "full" {
		return fmt.Errorf("仅全量任务支持暂停")
	}
	status, step := "running", "sync_data"
	if pause {
		status, step = "paused", "paused"
	}
	return s.execMgr.setPause(id, pause, func() error {
		if err := s.state(id, status, step, true); err != nil {
			return err
		}
		s.syncStarter.progressMgr.setStatus(id, status)
		return nil
	})
}
func (s *TaskControlService) Pause(id string) error  { return s.changePause(id, true) }
func (s *TaskControlService) Resume(id string) error { return s.changePause(id, false) }

// GetProgress 获取任务进度
func (s *TaskControlService) GetProgress(taskID string) *TaskProgress {
	return s.syncStarter.progressMgr.GetProgress(taskID)
}

// GetStepStatus 获取任务步骤状态
func (s *TaskControlService) GetStepStatus(taskID string) map[string]string {
	if s.tableStatusSvc == nil {
		return nil
	}
	result, err := s.tableStatusSvc.GetAllStepStatus(taskID)
	if err != nil {
		return nil
	}
	return result
}

// startIncremental 启动增量同步
func (s *TaskControlService) startIncremental(ctx context.Context, task *models.SyncTask, taskID, sourceDSN string, targets []TargetInfo) error {
	var config TaskConfig
	if err := json.Unmarshal([]byte(task.Config), &config); err != nil {
		return fmt.Errorf("解析任务配置失败: %w", err)
	}
	return s.incrSync.Start(ctx, taskID, &config, sourceDSN, targets)
}

// buildDSN 根据数据源 ID 构建连接字符串
func (s *TaskControlService) buildDSN(dsID string) (string, error) {
	var ds models.DataSource
	if err := s.db.First(&ds, "id = ?", dsID).Error; err != nil {
		return "", fmt.Errorf("数据源不存在: %w", err)
	}

	var password string
	if ds.CredentialID != nil && *ds.CredentialID != "" {
		cred, err := s.credSvc.GetByIDWithPassword(*ds.CredentialID)
		if err != nil {
			return "", err
		}
		ds.Username = cred.Username
		decrypted, err := s.credSvc.DecryptPassword(cred)
		if err != nil {
			return "", err
		}
		password = decrypted
	} else {
		decrypted, err := s.credSvc.DecryptString(ds.Password)
		if err != nil {
			return "", err
		}
		password = decrypted
	}

	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local&timeout=10s",
		ds.Username, password, ds.Host, ds.Port, ds.DatabaseName), nil
}

// buildTargetInfo 构建目标数据源信息（含 DSN + 名称）
func (s *TaskControlService) buildTargetInfo(dsID string) (TargetInfo, error) {
	var ds models.DataSource
	if err := s.db.First(&ds, "id = ?", dsID).Error; err != nil {
		return TargetInfo{}, fmt.Errorf("数据源不存在: %w", err)
	}

	var password string
	if ds.CredentialID != nil && *ds.CredentialID != "" {
		cred, err := s.credSvc.GetByIDWithPassword(*ds.CredentialID)
		if err != nil {
			return TargetInfo{}, err
		}
		ds.Username = cred.Username
		decrypted, err := s.credSvc.DecryptPassword(cred)
		if err != nil {
			return TargetInfo{}, err
		}
		password = decrypted
	} else {
		decrypted, err := s.credSvc.DecryptString(ds.Password)
		if err != nil {
			return TargetInfo{}, err
		}
		password = decrypted
	}

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local&timeout=10s",
		ds.Username, password, ds.Host, ds.Port, ds.DatabaseName)

	return TargetInfo{
		ID:   ds.ID,
		DSN:  dsn,
		Name: ds.Name,
	}, nil
}
