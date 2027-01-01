package routers

import (
	"datatrace/common"
	"datatrace/services"
	"github.com/gin-gonic/gin"
	"strconv"
	"time"
)

func registerBI(r *gin.Engine, g *gin.RouterGroup, b *services.BI) {
	r.GET("/metrics", func(c *gin.Context) {
		c.Header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		b.Export(c.Writer)
	})
	respond := func(c *gin.Context) func(any, error) {
		return func(data any, err error) {
			if err != nil {
				common.BadRequest(c, err.Error())
				return
			}
			common.Success(c, data)
		}
	}
	for _, kind := range []string{"dashboard", "performance"} {
		g.GET("/"+kind, func(c *gin.Context) {
			from, _ := strconv.ParseInt(c.Query("from"), 10, 64)
			to, _ := strconv.ParseInt(c.Query("to"), 10, 64)
			if to == 0 {
				to = time.Now().UnixMilli()
			}
			if from == 0 {
				from = to - 86400000
			}
			if from < 0 || to <= from || to-from > 3650*86400000 {
				common.BadRequest(c, "查询时间无效")
				return
			}
			ctx := c.Request.Context()
			if kind == "performance" {
				respond(c)(b.Performance(ctx, from, to, c.Query("task_id"), c.Query("target_id")))
				return
			}
			filter := services.BIDim{TaskID: c.Query("task_id"), TargetID: c.Query("target_id"), SourceID: c.Query("source_id"), SourceDB: c.Query("source_db"), SourceTable: c.Query("source_table"), TargetDB: c.Query("target_db"), TargetTable: c.Query("target_table"), Phase: c.Query("phase")}
			respond(c)(b.Dashboard(ctx, from, to, filter, c.Query("compare")))
		})
	}
	for _, kind := range []string{"settings", "rules"} {
		g.GET("/"+kind, func(c *gin.Context) { respond(c)(b.Config(kind, nil)) })
		g.PUT("/"+kind, func(c *gin.Context) {
			var v map[string]float64
			if c.ShouldBindJSON(&v) != nil {
				common.BadRequest(c, "参数无效")
				return
			}
			respond(c)(b.Config(kind, v))
		})
	}
	g.GET("/errors", func(c *gin.Context) {
		var f services.LogFilter
		if c.ShouldBindQuery(&f) != nil {
			common.BadRequest(c, "无效的筛选条件")
			return
		}
		respond(c)(b.Errors(c.Request.Context(), f))
	})
	g.GET("/alerts", func(c *gin.Context) {
		from, _ := strconv.ParseInt(c.Query("from"), 10, 64)
		to, _ := strconv.ParseInt(c.Query("to"), 10, 64)
		respond(c)(b.Alerts(c.Request.Context(), c.Query("task_id"), from, to))
	})
	for _, kind := range []string{"checks", "repairs"} {
		g.GET("/"+kind, func(c *gin.Context) { respond(c)(b.CheckList(c.Request.Context(), kind, 0)) })
	}
	g.POST("/checks", func(c *gin.Context) {
		var req services.CheckRequest
		if c.ShouldBindJSON(&req) != nil {
			common.BadRequest(c, "校验参数无效")
			return
		}
		respond(c)(b.StartCheck(req))
	})
	id := func(c *gin.Context) uint { n, _ := strconv.ParseUint(c.Param("id"), 10, 32); return uint(n) }
	g.GET("/checks/:id/differences", func(c *gin.Context) { respond(c)(b.CheckList(c.Request.Context(), "differences", id(c))) })
	g.DELETE("/checks/:id/schedule", func(c *gin.Context) { respond(c)(true, b.StopSchedule(id(c))) })
	g.POST("/differences/:id/repair", func(c *gin.Context) {
		var v struct{ Confirm string }
		if id(c) == 0 || c.ShouldBindJSON(&v) != nil || v.Confirm == "" {
			common.BadRequest(c, "请确认目标表和主键")
			return
		}
		respond(c)(b.Repair(c.Request.Context(), id(c), v.Confirm))
	})
}
