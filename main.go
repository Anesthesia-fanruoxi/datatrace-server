package main

import (
	"context"
	"datatrace/app"
	"datatrace/config"
	"datatrace/database"
	"datatrace/routers"
	"datatrace/services"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
)

func main() {
	// 1. 加载配置
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("❌ 加载配置失败: %v", err)
	}

	endpoint := os.Getenv("DATATRACE_VLOGS")
	if endpoint == "" {
		endpoint = cfg.VLogs
	}
	ctx, cancel := context.WithCancel(context.Background())
	logs := services.NewSystemLogs(ctx, endpoint, cfg.Logging.QueueSize)
	logs.Capture(cfg.Logging.Console || logs == nil, cfg.Logging.Level == "debug")
	flush := func() { cancel(); logs.Wait() }
	defer flush()
	fatal := func(format string, err error) { log.Printf("[ERROR] "+format, err); flush(); os.Exit(1) }

	// 2. 初始化 MySQL
	db, err := database.InitDB(&cfg.Database)
	for delay := time.Second; err != nil && services.TemporaryConnectionError(err); delay = min(delay*2, 30*time.Second) {
		log.Printf("管理数据库暂未就绪，%s 后重试", delay)
		time.Sleep(delay)
		db, err = database.InitDB(&cfg.Database)
	}
	if err != nil {
		fatal("初始化数据库失败: %v", err)
	}

	// 3. 初始化 Redis（可选，失败不阻止启动）
	redisClient, err := database.InitRedis(&cfg.Redis)
	if err != nil {
		log.Printf("⚠️ Redis 初始化失败（将降级到内存缓存）: %v", err)
	}

	// 4. 创建 AppContainer（依赖注入）
	application, err := app.NewAppContainer(cfg, db, redisClient, logs)
	if err != nil {
		fatal("❌ 初始化 AppContainer 失败: %v", err)
	}
	defer application.Shutdown()

	// 5. 启动应用
	if err := application.Start(); err != nil {
		fatal("❌ 启动应用失败: %v", err)
	}

	// 6. 设置 Gin
	gin.SetMode(cfg.Server.Mode)
	r := routers.SetupRouter(application)

	// 7. 启动服务器
	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	log.Printf("HTTP 服务监听 %s", addr)
	// 优雅关闭
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		sig := <-sigCh
		log.Printf("收到信号 %v，正在关闭...", sig)
		application.Shutdown()
		flush()
		os.Exit(0)
	}()

	if err := r.Run(addr); err != nil {
		fatal("❌ 启动服务器失败: %v", err)
	}
}
