package api

import (
	"datatrace/common"
	"datatrace/services"
	"time"

	"github.com/gin-gonic/gin"
)

// TaskControlAPI 任务控制 API
type TaskControlAPI struct {
	service        *services.TaskControlService
	logSvc         *services.SystemLogs
	tableStatusSvc *services.TaskTableStatusService
}

// NewTaskControlAPI 创建任务控制 API
func NewTaskControlAPI(svc *services.TaskControlService, logSvc *services.SystemLogs, tableStatusSvc *services.TaskTableStatusService) *TaskControlAPI {
	return &TaskControlAPI{service: svc, logSvc: logSvc, tableStatusSvc: tableStatusSvc}
}

// Start 启动任务
func (api *TaskControlAPI) Start(c *gin.Context) {
	id := c.Param("id")
	if err := api.service.Start(id); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	common.Success(c, gin.H{"message": "任务已启动"})
}

// Stop 停止任务
func (api *TaskControlAPI) Stop(c *gin.Context) {
	id := c.Param("id")
	if err := api.service.Stop(id); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	common.Success(c, gin.H{"message": "任务已停止"})
}

// Pause 暂停任务
func (api *TaskControlAPI) Pause(c *gin.Context) {
	id := c.Param("id")
	if err := api.service.Pause(id); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	common.Success(c, gin.H{"message": "任务已暂停"})
}

// Resume 恢复任务
func (api *TaskControlAPI) Resume(c *gin.Context) {
	id := c.Param("id")
	if err := api.service.Resume(id); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	common.Success(c, gin.H{"message": "任务已恢复"})
}

// GetProgress 获取任务进度
func (api *TaskControlAPI) GetProgress(c *gin.Context) {
	id := c.Param("id")
	if c.Query("summary") == "performance" {
		common.Success(c, api.service.Performance(id))
		return
	}
	progress := api.service.GetProgress(id)
	if progress == nil {
		common.Success(c, gin.H{"message": "暂无进度信息"})
		return
	}
	common.Success(c, progress)
}

// GetLogs 按时间正序返回最近的任务日志。
func (api *TaskControlAPI) GetLogs(c *gin.Context) {
	rows, err := api.logSvc.Search(c.Request.Context(), services.LogFilter{Task: c.Param("id"), Limit: 500, From: time.Now().Add(-14 * 24 * time.Hour).UnixMilli()})
	if err != nil {
		common.InternalServerError(c, "历史日志暂不可用")
		return
	}
	entries := make([]map[string]string, 0, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		entries = append(entries, rows[i].Entry())
	}
	common.Success(c, entries)
}

// GetTableStatus 获取任务表同步状态
func (api *TaskControlAPI) GetTableStatus(c *gin.Context) {
	id := c.Param("id")
	if api.tableStatusSvc == nil {
		common.Success(c, gin.H{})
		return
	}
	status, err := api.tableStatusSvc.GetAllTableStatus(id)
	if err != nil || len(status) == 0 {
		common.Success(c, gin.H{})
		return
	}
	common.Success(c, status)
}

// GetStepStatus 获取任务步骤状态
func (api *TaskControlAPI) GetStepStatus(c *gin.Context) {
	id := c.Param("id")
	status := api.service.GetStepStatus(id)
	if len(status) == 0 {
		common.Success(c, gin.H{})
		return
	}
	common.Success(c, status)
}

func (api *TaskControlAPI) LiveStatuses(c *gin.Context) {
	common.Success(c, api.service.LiveStatuses())
}
func (api *TaskControlAPI) OnlineChange(c *gin.Context) {
	var req services.UpdateTaskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	if err := api.service.OnlineChange(c.Param("id"), &req, c.Query("preview") == "true"); err != nil {
		common.BadRequest(c, err.Error())
		return
	}
	common.Success(c, gin.H{"accepted": c.Query("preview") != "true"})
}
