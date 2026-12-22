package services

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/go-mysql-org/go-mysql/mysql"
	"sync"
	"time"
)

// Progress is transient. Durable recovery always uses the target checkpoint.
type LiveStatus struct {
	Version   string  `json:"version,omitempty"`
	Phase     string  `json:"phase"`
	Table     string  `json:"table"`
	Error     string  `json:"error,omitempty"`
	Rows      int64   `json:"rows"`
	Total     int64   `json:"total"`
	Rate      float64 `json:"rate"`
	Completed int     `json:"completed"`
	Tables    int     `json:"tables"`
	Pending   int     `json:"pending"`
	Retention int64   `json:"retention"`
	Elapsed   int64   `json:"elapsed"`
}
type liveJob struct {
	mu                sync.Mutex
	state             LiveStatus
	start, tableStart time.Time
	waiting           map[string]mysql.Position
}

func (j *liveJob) status() LiveStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	s := j.state
	if s.Phase == "backfill" || s.Phase == "catchup" {
		s.Elapsed = int64(time.Since(j.start).Seconds())
		if !j.tableStart.IsZero() && s.Phase == "backfill" {
			s.Rate = float64(s.Rows) / max(0.001, time.Since(j.tableStart).Seconds())
		}
	}
	return s
}
func (j *liveJob) begin(name string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.state.Table = name
	j.state.Rows = 0
	j.state.Total = 0
	j.tableStart = time.Now()
}
func (j *liveJob) progress(rows, total int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.state.Rows = rows
	j.state.Total = total
}
func (j *liveJob) complete() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.state.Completed++
}
func (j *liveJob) fail(err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.state.Phase = "failed"
	j.state.Error = err.Error()
}
func (j *liveJob) activate(version string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.state.Version = version
	j.state.Pending = len(j.waiting)
	j.state.Phase = "catchup"
	if len(j.waiting) == 0 {
		j.state.Phase = "normal"
	}
}
func (t *replicaTarget) observe(p mysql.Position) {
	j := t.job
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if goal, ok := j.waiting[t.checkpointID]; ok && p.Compare(goal) >= 0 {
		delete(j.waiting, t.checkpointID)
		j.state.Pending = len(j.waiting)
		if j.state.Pending == 0 {
			j.state.Phase = "normal"
		}
	}
}
func (c *TaskControlService) LiveStatuses() map[string]LiveStatus {
	result := map[string]LiveStatus{}
	c.incrSync.live.Range(func(k, v any) bool {
		if j := v.(*liveTask).job.Load(); j != nil {
			result[k.(string)] = j.status()
		}
		return true
	})
	return result
}
func (c *TaskControlService) OnlineChange(id string, req *UpdateTaskRequest, preview bool) error {
	task, err := c.taskSvc.GetByID(id)
	if err != nil {
		return err
	}
	if !task.IsRunning || req.ExpectedPlan == "" || req.ExpectedPlan != task.CheckpointPlan {
		return fmt.Errorf("任务状态或映射已变化，请刷新后再调整")
	}
	return c.changeLive(task, req, preview, true)
}

// A snapshot is useless if its first required transaction has already expired.
func checkBinlog(ctx context.Context, db *sql.DB, p mysql.Position, gtid string, useGTID bool) error {
	if useGTID {
		var ok bool
		if err := db.QueryRowContext(ctx, "SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, ?)", gtid).Scan(&ok); err != nil {
			return err
		}
		if ok {
			return nil
		}
	} else {
		rows, err := db.QueryContext(ctx, "SHOW BINARY LOGS")
		if err != nil {
			return err
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			return err
		}
		args := make([]any, len(cols))
		for i := range args {
			args[i] = new(any)
		}
		var name string
		var size uint64
		args[0] = &name
		args[1] = &size
		for rows.Next() {
			if err = rows.Scan(args...); err != nil {
				return err
			}
			if name == p.Name && size >= uint64(p.Pos) {
				return nil
			}
		}
		if err = rows.Err(); err != nil {
			return err
		}
	}
	return fmt.Errorf("所需 Binlog 已清理或位点不可用 %s，请延长源库日志保留期并重新建立基线", p)
}
