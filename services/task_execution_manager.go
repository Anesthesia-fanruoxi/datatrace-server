package services

import (
	"context"
	"fmt"
	"sync"
)

// TaskExecution 运行中的任务实例
type TaskExecution struct {
	TaskID string
	Cancel context.CancelFunc
	Ctx    context.Context
	gate   *pauseGate
	done   chan struct{}
	cause  context.CancelCauseFunc
}

var (
	ErrTaskStopped = fmt.Errorf("task stopped by user")
	ErrAppShutdown = fmt.Errorf("application shutdown")
)

// TaskExecutionManager 运行实例管理
type TaskExecutionManager struct {
	mu      sync.RWMutex
	closing bool
	running map[string]*TaskExecution // taskID → execution
}

// NewTaskExecutionManager 创建运行实例管理器
func NewTaskExecutionManager() *TaskExecutionManager {
	return &TaskExecutionManager{
		running: make(map[string]*TaskExecution),
	}
}

type pauseGate struct {
	mu     sync.Mutex
	paused chan struct{}
}
type gateKey struct{}

func waitForResume(ctx context.Context) error {
	g, _ := ctx.Value(gateKey{}).(*pauseGate)
	if g == nil {
		return ctx.Err()
	}
	g.mu.Lock()
	ch := g.paused
	g.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}
func (m *TaskExecutionManager) Register(id string) (context.Context, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return nil, ErrAppShutdown
	}
	if m.running[id] != nil {
		return nil, fmt.Errorf("任务已运行")
	}
	g := &pauseGate{}
	ctx, cancel := context.WithCancelCause(context.WithValue(context.Background(), gateKey{}, g))
	m.running[id] = &TaskExecution{TaskID: id, Ctx: ctx, Cancel: func() { cancel(ErrTaskStopped) }, cause: cancel, gate: g, done: make(chan struct{})}
	return ctx, nil
}
func (m *TaskExecutionManager) setPause(id string, pause bool, save func() error) error {
	m.mu.RLock()
	x := m.running[id]
	m.mu.RUnlock()
	if x == nil || x.Ctx.Err() != nil {
		return fmt.Errorf("任务未运行")
	}
	g := x.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if x.Ctx.Err() != nil {
		return fmt.Errorf("任务已结束")
	}
	if pause == (g.paused != nil) {
		return fmt.Errorf("任务状态不匹配")
	}
	if err := save(); err != nil {
		return err
	}
	if pause {
		g.paused = make(chan struct{})
	} else {
		close(g.paused)
		g.paused = nil
	}
	return nil
}

// Unregister 移除运行中的任务
func (m *TaskExecutionManager) Unregister(taskID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if x := m.running[taskID]; x != nil {
		x.cause(context.Canceled)
		close(x.done)
		delete(m.running, taskID)
	}
}

// Cancel 取消任务并等待清理完成
func (m *TaskExecutionManager) Cancel(taskID string) bool {
	m.mu.RLock()
	exec, ok := m.running[taskID]
	m.mu.RUnlock()

	if !ok {
		return false
	}
	exec.Cancel()
	<-exec.done
	return true
}

func (m *TaskExecutionManager) stop(id string, persist func() error) error {
	m.mu.RLock()
	x := m.running[id]
	m.mu.RUnlock()
	if x == nil {
		return fmt.Errorf("任务未运行")
	}
	x.gate.mu.Lock()
	if x.Ctx.Err() != nil {
		x.gate.mu.Unlock()
		return fmt.Errorf("任务已结束")
	}
	if err := persist(); err != nil {
		x.gate.mu.Unlock()
		return err
	}
	x.Cancel()
	x.gate.mu.Unlock()
	<-x.done
	return nil
}

// IsRunning 检查任务是否运行中
func (m *TaskExecutionManager) IsRunning(taskID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.running[taskID]
	return ok
}

// GetRunningTasks 获取所有运行中的任务 ID
func (m *TaskExecutionManager) GetRunningTasks() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.running))
	for id := range m.running {
		ids = append(ids, id)
	}
	return ids
}

// ShutdownAll 停止所有运行中的任务
func (m *TaskExecutionManager) ShutdownAll() {
	m.mu.Lock()
	m.closing = true
	var done []chan struct{}
	for _, x := range m.running {
		x.cause(ErrAppShutdown)
		done = append(done, x.done)
	}
	m.mu.Unlock()
	for _, ch := range done {
		<-ch
	}
}
