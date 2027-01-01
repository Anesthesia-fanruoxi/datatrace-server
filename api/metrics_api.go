package api

import (
	"datatrace/common"
	"datatrace/services"
	"time"

	"github.com/gin-gonic/gin"
)

// MetricsAPI 指标查询 API
type MetricsAPI struct {
	service *services.SyncMetrics
}

// NewMetricsAPI 创建指标 API
func NewMetricsAPI(svc *services.SyncMetrics) *MetricsAPI {
	return &MetricsAPI{service: svc}
}

// GetWriteStats 返回 目标库 写入操作统计（INSERT/UPDATE/DELETE 计数、速率及分表明细）
func (api *MetricsAPI) GetWriteStats(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	common.Success(c, api.service.WriteStats(time.Now()))
}
