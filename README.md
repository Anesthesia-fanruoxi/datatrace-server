# DataTrace 数据同步系统

DataTrace 是一个基于 Go + Gin 的 MySQL 数据同步平台，支持全量同步和基于 Binlog/GTID 的增量实时同步，提供 Web UI 配置向导和实时监控。

## 部署与开发

完整部署将两个仓库并排放置，在 datatrace-server 目录执行 `docker compose up -d --build --wait`。默认入口为 http://127.0.0.1:8090 。升级前先阅读 [卷迁移与备份](docs/compose.md)。远程访问须配置认证网关。

本地开发使用 Go 1.25、管理 MySQL 和独立 Vue 开发服务。按 [开发中间件](docs/middleware-dev.md) 配置本地 config.yaml，保留已有加密密钥，运行 `go run .`。VictoriaLogs 提供历史日志；Kafka 为可选增量消息存储（不可用时自动降级直连 Binlog）。

- [运行架构与上线检查](docs/architecture/运行架构.md) · [断点恢复和在线调整](docs/incremental-operations.md)
- [Kafka 增量缓冲（可选，已接入）](docs/architecture/Kafka.md) · [问题排查与 vlog 工具](docs/问题排查指南.md) · [文档索引](docs/README.md)

## 📡 API 接口

### 凭据管理 `/api/v1/credentials`

```
GET    /          # 列表
GET    /:id       # 详情
POST   /          # 创建
PUT    /:id       # 更新
DELETE /:id       # 删除
POST   /:id/test  # 连通性测试（默认测试所有引用该凭据的数据源，可传 host/port 临时覆盖）
```

### 数据源管理 `/api/v1/datasources`

```
GET    /                          # 列表
GET    /:id                       # 详情
POST   /                          # 创建
PUT    /:id                       # 更新
DELETE /:id                       # 删除
POST   /test                      # 测试连通性（按 payload）
POST   /:id/test                  # 测试连通性（按 ID）
GET    /:id/databases             # 查询库列表
GET    /:id/tables                # 查询表列表
GET    /:id/database-tables       # 查询所有库表
GET    /:id/tables/:database/:table/columns  # 查询表字段
GET    /health                    # 健康检查列表（healthy/unhealthy/unknown）
POST   /:id/health                # 立即健康检查
```

数据源支持 `role`（`source` / `target` / `both`）；未显式设置的存量数据源会按任务引用推断角色。

### 任务管理 `/api/v1/tasks`

```
GET    /              # 列表
GET    /:id           # 详情
POST   /              # 创建
PUT    /:id           # 更新
DELETE /:id           # 删除
GET    /stats         # 统计概览
GET    /:id/config    # 任务配置详情
GET    /:id/config-view  # 配置视图（含字段元数据）
PUT    /:id/config    # 更新配置
POST   /:id/start     # 启动任务
POST   /:id/stop      # 停止任务
POST   /:id/pause     # 暂停任务
POST   /:id/resume    # 恢复任务
GET    /:id/progress  # 同步进度
GET    /:id/logs      # 任务日志
GET    /live-status   # 实时状态
POST   /:id/online    # 在线调整
GET    /:id/table-status  # 表级状态
GET    /:id/step-status   # 步骤状态
```

### 系统与实时推送

| GET 路径 | 用途 |
|---|---|
| `/health` | HTTP 存活检查 |
| `/api/v1/sse` | 事件流，支持 topics、task_id |
| `/api/v1/system/middleware` | 管理库、VictoriaLogs、数据源、Kafka、增量分组和日志状态 |
| `/api/v1/system/kafka` | Kafka 状态、flows 位点/积压与最近消息（每 2 秒刷新） |
| `/api/v1/system/logs` | 按 task_id、source_id、target_id、database、table_name、kind、level、q 过滤，from 和 to 为毫秒时间戳，limit 指定条数 |
| `/api/v1/metrics/write-stats` | 内置目标库统计（今日新增、修改、删除、跳过行数，最近 5 个完整分钟平均速率及分表明细） |

路由见 [router.go](routers/router.go) 和 [system.go](routers/system.go)。历史日志按 VictoriaLogs 保留策略过期。

## 📄 License

MIT License

## 数据分析 BI

前端入口 `/bi`，接口前缀 `/api/v1/bi`。部署、统计口径及修复流程见 [内置 BI 分析中心](docs/middleware-dev.md#内置-bi-分析中心)。
