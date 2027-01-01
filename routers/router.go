package routers

import (
	"datatrace/api"
	"datatrace/app"
	"datatrace/services"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// SetupRouter 设置路由，接收 AppContainer 注入依赖
func SetupRouter(application *app.AppContainer) *gin.Engine {
	r := gin.New()

	r.Use(func(c *gin.Context) {
		start := time.Now()
		defer func() {
			path := c.FullPath()
			row := services.SystemLog{Kind: "http", Level: "info"}
			if recover() != nil {
				row.Stack = services.Stack()
				c.AbortWithStatus(500)
			}
			code := c.Writer.Status()
			if code < 400 && (path == "/health" || path == "/api/v1/system/logs" || path == "/api/v1/system/middleware" || !strings.HasPrefix(path, "/api/")) {
				return
			}
			if code >= 500 || row.Stack != "" {
				row.Level = "error"
			} else if code >= 400 {
				row.Level = "warn"
			}
			if path == "" {
				path = "unmatched"
			}
			row.Message = fmt.Sprintf("%s %s · %d · %d ms", c.Request.Method, path, code, time.Since(start).Milliseconds())
			application.SystemLogs.Emit(row)
		}()
		c.Next()
	})

	// 健康检查
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	// SSE 统一端点
	r.GET("/api/v1/sse", application.SSEHub.Handler())

	// API 路由组
	v1 := r.Group("/api/v1")
	registerSystem(v1, application)
	registerBI(r, v1.Group("/bi"), application.BI)

	// 概览页聚合接口（一次返回全部数据）
	overviewAPI := api.NewOverviewAPI(application.OverviewSvc)
	v1.GET("/overview", overviewAPI.GetOverview)

	// 写入操作统计（目标库提交统计）
	metricsAPI := api.NewMetricsAPI(application.SyncMetrics)
	v1.GET("/metrics/write-stats", metricsAPI.GetWriteStats)

	// 凭据管理
	credentialAPI := api.NewCredentialAPI(application.CredentialSvc)
	credentials := v1.Group("/credentials")
	{
		credentials.GET("", credentialAPI.List)
		credentials.GET("/:id", credentialAPI.Get)
		credentials.POST("", credentialAPI.Create)
		credentials.PUT("/:id", credentialAPI.Update)
		credentials.DELETE("/:id", credentialAPI.Delete)
		credentials.POST("/:id/test", credentialAPI.TestConnection)
	}

	// 数据源管理
	datasourceAPI := api.NewDataSourceAPI(application.DataSourceSvc, application.HealthCheckSvc)
	datasources := v1.Group("/datasources")
	{
		datasources.GET("", datasourceAPI.List)
		datasources.GET("/:id", datasourceAPI.Get)
		datasources.POST("", datasourceAPI.Create)
		datasources.PUT("/:id", datasourceAPI.Update)
		datasources.DELETE("/:id", datasourceAPI.Delete)
		datasources.POST("/test", datasourceAPI.TestConnection) // 无 ID，按 payload 测试（必须放在 /:id/test 之前）
		datasources.POST("/:id/test", datasourceAPI.TestConnection)
		datasources.GET("/:id/databases", datasourceAPI.GetDatabases)
		datasources.GET("/:id/tables", datasourceAPI.GetTables)
		datasources.GET("/:id/database-tables", datasourceAPI.GetDatabaseTables)
		datasources.GET("/:id/tables/:database/:table/columns", datasourceAPI.GetTableColumns)
		datasources.GET("/health", datasourceAPI.GetHealth)
		datasources.POST("/:id/health", datasourceAPI.CheckHealth)
	}

	// 任务管理
	taskAPI := api.NewTaskAPI(application.TaskSvc)
	tasks := v1.Group("/tasks")
	{
		tasks.GET("", taskAPI.List)
		tasks.GET("/:id", taskAPI.Get)
		tasks.POST("", taskAPI.Create)
		tasks.PUT("/:id", taskAPI.Update)
		tasks.DELETE("/:id", taskAPI.Delete)
		tasks.GET("/:id/config", taskAPI.GetConfig)
		tasks.GET("/:id/config-view", taskAPI.GetConfigView)
		tasks.PUT("/:id/config", taskAPI.UpdateConfig)
		tasks.GET("/stats", taskAPI.GetStats)

		// 任务控制
		if application.TaskControlSvc != nil {
			controlAPI := api.NewTaskControlAPI(application.TaskControlSvc, application.SystemLogs, application.TableStatusSvc)
			tasks.GET("/live-status", controlAPI.LiveStatuses)
			tasks.POST("/:id/online", controlAPI.OnlineChange)
			tasks.POST("/:id/start", controlAPI.Start)
			tasks.POST("/:id/stop", controlAPI.Stop)
			tasks.POST("/:id/pause", controlAPI.Pause)
			tasks.POST("/:id/resume", controlAPI.Resume)
			tasks.GET("/:id/progress", controlAPI.GetProgress)
			tasks.GET("/:id/logs", controlAPI.GetLogs)

			tasks.GET("/:id/table-status", controlAPI.GetTableStatus)
			tasks.GET("/:id/step-status", controlAPI.GetStepStatus)
		}
	}

	// Only the distribution image contains a built Vue application.
	if _, err := os.Stat("web/index.html"); err == nil {
		r.Static("/assets", "web/assets")
		for _, route := range []string{"/", "/bi", "/overview", "/datasources", "/credentials", "/taskconfig", "/taskmonitor", "/system/middleware", "/system/logs"} {
			r.StaticFile(route, "web/index.html")
		}
	}
	return r
}
