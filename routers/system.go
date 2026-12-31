package routers

import (
	"context"
	"datatrace/app"
	"datatrace/common"
	"datatrace/models"
	"datatrace/services"
	"github.com/gin-gonic/gin"
	"runtime"
	"time"
)

func registerSystem(v1 *gin.RouterGroup, a *app.AppContainer) {
	started := time.Now()
	v1.GET("/system/middleware", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 4*time.Second)
		defer cancel()
		dbInfo := gin.H{"status": "unhealthy"}
		cache := gin.H{"status": "disabled"}
		sources := []gin.H{}
		tasks := map[string]string{}
		var failed int
		db, err := a.DB.DB()
		if err == nil {
			stats := db.Stats()
			dbInfo["open"], dbInfo["busy"], dbInfo["limit"], dbInfo["waits"] = stats.OpenConnections, stats.InUse, stats.MaxOpenConnections, stats.WaitCount
			probe, stop := context.WithTimeout(ctx, time.Second)
			start := time.Now()
			if db.PingContext(probe) == nil {
				dbInfo["latency"] = time.Since(start).Milliseconds()
				dbInfo["status"] = "healthy"
			}
			stop()
			if dbInfo["status"] == "healthy" {
				var ds []models.DataSource
				var active []models.SyncTask
				if a.DB.WithContext(ctx).Select("id", "name").Order("name").Find(&ds).Error != nil || a.DB.WithContext(ctx).Select("id", "name", "status").Find(&active).Error != nil {
					dbInfo["status"] = "unhealthy"
				} else {
					for _, d := range ds {
						st := a.HealthCheckSvc.GetStatus(d.ID)
						sources = append(sources, gin.H{"id": d.ID, "name": d.Name, "status": st.Status, "latency": st.LatencyMs, "checked": st.LastCheckedAt})
					}
					for _, t := range active {
						tasks[t.ID] = t.Name
						if t.Status == "failed" {
							failed++
						}
					}
				}
			}
		}
		if a.Config.Redis.Enabled {
			cache["status"] = "fallback"
			if a.Redis != nil {
				cache["status"] = "unhealthy"
				probe, stop := context.WithTimeout(ctx, time.Second)
				if a.Redis.Ping(probe).Err() == nil {
					cache["status"] = "healthy"
				}
				stop()
				stats := a.Redis.PoolStats()
				cache["open"], cache["idle"], cache["timeouts"] = stats.TotalConns, stats.IdleConns, stats.Timeouts
			}
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		c.Header("Cache-Control", "no-store")
		common.Success(c, gin.H{"sample": time.Now(), "uptime": int64(time.Since(started).Seconds()), "heap": mem.HeapAlloc, "goroutines": runtime.NumGoroutine(), "running": len(a.ExecMgr.GetRunningTasks()), "failed": failed, "mysql": dbInfo, "cache": cache, "logs": a.SystemLogs.Stats(ctx), "sources": sources, "groups": a.IncrSync.GroupStats(), "tasks": tasks})
	})
	v1.GET("/system/logs", func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		var filter services.LogFilter
		if err := c.ShouldBindQuery(&filter); err != nil {
			common.BadRequest(c, "日志参数无效")
			return
		}
		list, err := a.SystemLogs.Search(c.Request.Context(), filter)
		if err != nil {
			common.InternalServerError(c, "暂时无法读取集中日志")
			return
		}
		common.Success(c, list)
	})
}
