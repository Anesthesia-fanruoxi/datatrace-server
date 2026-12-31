package api

import (
	"datatrace/common"
	"datatrace/services"

	"github.com/gin-gonic/gin"
)

// MetricsAPI 指标查询 API（VictoriaMetrics）
type MetricsAPI struct {
	service *services.WriteMetricsService
}

// NewMetricsAPI 创建指标 API
func NewMetricsAPI(svc *services.WriteMetricsService) *MetricsAPI {
	return &MetricsAPI{service: svc}
}

// GetWriteStats 返回 loadgen 写入操作统计（INSERT/UPDATE/DELETE 计数、速率及分表明细）
func (api *MetricsAPI) GetWriteStats(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	common.Success(c, api.service.GetWriteStats(c.Request.Context()))
}
