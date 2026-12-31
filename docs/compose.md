# DataTrace 单机部署

[运行架构与上线检查](architecture/运行架构.md) · [Kafka 增量缓冲](architecture/Kafka.md)

MySQL 9.7.4.1 使用独立的 `metadata97` 卷。旧版 `metadata` 卷会保留，新库初始为空。已有 8.0 数据时请先停写并备份，按 8.0 → 8.4 LTS → 9.7 LTS 的路径迁移，保留原加密密钥。核对任务状态及目标断点后再启动后端。不要把 8.0 数据目录直接挂给 9.7。

## 开机恢复

首次部署后，确保宿主机在开机时启动 Docker 引擎。app、mysql 和 vlogs 使用 `unless-stopped`。手动停止的容器不会自动拉起，执行 `docker compose down` 会移除容器，需重新执行 `docker compose up -d --wait`。常驻运行时保留容器及其卷。

管理库暂时不可达时应用退避等待。运行中的任务分别等待源库和目标库就绪，监控页显示恢复状态，期间可手动停止。暂停的全量任务等待用户继续。全量快照无法跨进程复用，恢复时会按原策略重新复制，可能清空目标表。追加模式中断后需人工核对，系统禁止自动重跑。增量阶段依赖源库仍保留所需 Binlog 和目标库仍保留有效断点。

将 datatrace-ui 和 datatrace-server 两个仓库放在同一目录下。使用支持 additional_contexts 的 Docker Compose 和 Linux 容器。在 datatrace-server 目录执行

```sh
docker compose up -d --build --wait
docker compose ps
```

首次构建需要访问镜像和依赖仓库。可通过 DATATRACE_GOPROXY 指定 Go 模块代理。管理入口默认绑定到 127.0.0.1:8090，可用 DATATRACE_PORT 改宿主机端口。此部署使用 Go 同时提供页面和 API，不依赖单独的启动程序。浏览器打开 /system/middleware 查看中间件状态。

## 安全边界

- 只有 app 发布端口。MySQL 与 VictoriaLogs 仅连接内部网络；Kafka 为可选增量通道，需要另行部署 broker 并在 `config.yaml` 配置 `kafka.brokers`（未配置或不可用时直连 Binlog）。app 还需主动访问业务源库和目标库。容器内 localhost 指向容器自身。
- 当前管理端没有完整的登录与权限控制。远程使用前请接入带身份认证和 TLS 的网关，并覆盖 API 与 SSE。不要直接将管理端绑定至公网。
- 首次启动的 init 容器离线生成管理库密码及凭据加密密钥。备份时一致保存 metadata97、settings、db-secret 三个卷，保护其读取权限。只恢复数据库可能导致无法解密历史凭据。正常停止使用 docker compose down，保留卷。不要在升级时删除卷。
- 应用不再创建本地日志文件或挂载 logs 卷。旧卷和文件不删除，也不自动导入。控制台由 logging.console 控制，未配置日志服务时保留控制台。Docker 自身可能保留标准输出。VictoriaLogs 通过 DATATRACE_VLOGS 或 config.yaml 中的 vlogs 配置，环境变量优先。仅允许可信客户端访问日志接口。

## 运行检查

- 监控页每 10 秒查询一次（Kafka 数据流每 2 秒刷新）。管理库和 VictoriaLogs 使用连接探测，Kafka 每 10 秒探测一次（不可用时增量自动降级直连 Binlog），数据源使用约 30 秒一轮的后台检查，最多并发 16 个。Redis 依赖已移除，缓存降级为进程内。分组断点和本次写入量来自运行中的增量任务，最近提交时间不等于复制延迟。
- VictoriaLogs 在完整部署中仅走内部网络。通过 VLOGS_RETENTION 和 VLOGS_MAX_DISK 调整保留时间和容量，默认 14 天和 10 GiB。应用通过 logging.queue_size 配置内存队列，默认 2048 条，最多 65536 条。每秒按最多 256 条一批发送，临时失败最多重试 3 次。正常关闭最多等待 4 秒。重试可能产生重复，队列满、发送失败、强制退出时可能丢失日志。发送数按 HTTP 成功返回统计，不能作为审计凭证。
- /system/logs 默认查询 24 小时，最长查询跨度 31 天，展示和导出最近 500 条。任务页读取近 14 天的最近 500 条并继续接收实时事件。未配置或无法连接日志服务时，历史查询会提示不可用。历史日志按保留策略过期，移除原来清空本地文件的 DELETE /api/v1/tasks/:id/logs 接口。HTTP 日志使用路由模板，跳过正常的健康检查、静态资源、监控和集中日志轮询。日志服务不保存 Binlog 或任务断点。
- 单机 Compose 通过进程重启和卷持久化保持运行。应用启动时会自动扫描上次仍处于 running 的任务，并从已提交断点继续。用户手动停止、暂停、失败和已完成的任务不会自动启动。若源库或目标库比应用晚启动，任务会在后台退避等待连接。不要并行启动多个共享同一管理库的同步服务。高可用上线前需实现任务所有权与故障转移，验证多源峰值、长时间积压、日志过期、磁盘耗尽和节点故障恢复。详见 incremental-operations.md。
