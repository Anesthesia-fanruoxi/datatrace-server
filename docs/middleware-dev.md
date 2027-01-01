# 本地开发用中间件

MySQL 9.7.4.1 使用独立的 `metadata97` 卷。旧版 `metadata` 卷会保留，新库初始为空。已有 8.0 数据时请先停写并备份，按 8.0 → 8.4 LTS → 9.7 LTS 的路径迁移，保留原加密密钥。核对任务状态及目标断点后再启动后端。不要把 8.0 数据目录直接挂给 9.7。


服务器执行 `docker compose -f compose.middleware.yaml up -d`。启动 MySQL、VictoriaLogs，以及可选增量通道使用的 Kafka（KRaft 单节点，无 ZooKeeper）。Kafka 未配置或不可用时，增量任务自动降级为直连 Binlog。

开发版在服务器内网地址 192.168.7.2 发布 MySQL 13306、VictoriaLogs 19428 和 Kafka 29092。部署到其他主机时请同步调整 compose.middleware.yaml 与本地 config.yaml。请用访问控制规则将端口限制到开发机，尤其是未配置鉴权的日志接口和包含业务行的 Kafka broker。Kafka 数据保存在 `kafka-data` 卷，清理该卷会使未消费的增量缓冲失效。

在本地 config.yaml 中更新以下字段并保留原有 security.encryption_key 和 logging 配置。DATATRACE_VLOGS 环境变量优先于 vlogs。

```yaml
vlogs: http://192.168.7.2:19428
kafka:
  brokers:
    - 192.168.7.2:29092
  topic_prefix: datatrace-cdc
  retention_hours: 168
server:
  host: 127.0.0.1
  port: 8090
  mode: release
database:
  host: 192.168.7.2
  port: 13306
  username: datatrace
  password: DataTrace_dev_8459
  database: datatrace
  max_open_conns: 30
  max_idle_conns: 5
```

明文密码仅供开发，首次创建空数据卷时生效。已有数据库沿用原密码，请勿删除数据卷。Kafka 留空 `brokers` 即禁用并直连 Binlog；Kafka 数据卷与源库 Binlog 保留期应覆盖最长中断与补数时间。

## 概览统计和恢复

概览按服务器自然日汇总各目标提交的行操作，同名库表跨目标合并。全量复制计入新增，在线补数在临时表改名成功后计入。跳过的行单列，重放去重的事务不计入。统计从启用时开始，管理库 `sync_metric_minutes` 保留 31 天，启动加载最近 48 小时，每 2 秒写入一次，正常关闭时再刷新。强制退出或写入管理库失败可能导致统计偏差。恢复同步使用目标断点，和面板计数独立。

增量阶段重启会暂时停止采集，恢复需要有效的目标断点、源库 Binlog 和使用 Kafka 时所需的消息。检查任务已回到增量阶段、消费积压、跳过行数及目标数据。`skip` 遇到可跳过的冲突会跳过整笔事务并推进断点。全量阶段中断的处理见 [开机恢复](compose.md#开机恢复)。

## 内置 BI 分析中心

访问 `/bi`。所有浏览器请求都走 DataTrace，性能历史由服务端查询内部 VictoriaMetrics。配置顶层 `vm_url` 或环境变量 `DATATRACE_VM_URL`，使用 `datatrace-server` 作为 Prometheus 抓取任务名，每 5 秒抓取后端 `GET /metrics`。不要把采集端点开放到公网。未连接 VM 时，业务汇总、校验和告警历史仍可用。

- 目标 MySQL 账号需要在断点库创建、读取、写入及清理 InnoDB 表 `_datatrace_bi_outbox`。全量表提交和增量事务把统计一起写入该表。每 2 秒汇总到管理库，通过回执处理管理库已提交、目标队列尚未确认的重启场景。不要删除断点、队列或未确认的回执。在线补表在重命名成功后另行记账，崩溃窗口内可能少计。概览保留原始分钟统计，多维 BI 从启用时起独立累计。
- 增删改按提交的行事件计，更新包含未改变字段值的更新事件。跳过、失败、重试及 Kafka 重复事务单列。跨表事务只在其中一张表上计一次，任务级失败和重复事务没有表名。字节数估算逻辑负载。延迟基于秒级 Binlog 时间戳，分位数按直方图估算。预计消化时间仅在有积压且净消费速度为正时可计算。
- `GET /api/v1/bi/dashboard` 接受毫秒 `from`、`to` 及任务、数据源、库表、阶段和对比周期。时间按分钟、小时或自然日桶查询，包含起始桶。`performance` 支持任务和目标端。`errors` 合并错误归档与 VictoriaLogs，`alerts` 返回最近 200 条告警。`settings` 和 `rules` 支持 GET、PUT，阈值 0 关闭告警。
- `POST /api/v1/bi/checks` 在已配置的跨源映射上启动 `count` 或 `content` 校验。范围边界是含端点的整数字符串。定时任务通过 `interval_minutes` 设置，使用 `DELETE /api/v1/bi/checks/:id/schedule` 取消。内容校验要求映射包含单列整数主键，每批最多 1000 行，批间限速。GTID 无法对齐时会标注独立快照，应在追平后复核。大表长事务会增加数据库历史版本保留压力。
- `GET /api/v1/bi/checks/:id/differences` 返回前 500 条差异，更多差异请缩小范围。修复前停止业务写入、确认追平、停止同步并备份。`POST /api/v1/bi/differences/:id/repair` 要求确认 `目标库.目标表/主键`，在事务内锁定并重新比较记录摘要。多余行将被删除。单行复检通过后提交，可用 `GET /api/v1/bi/repairs` 查看历史。修复后重新发起整段校验，原始校验结果保留。
- 默认保留分钟 31 天、小时 180 天、日 1095 天、校验 180 天、修复 365 天、错误归档与告警 90 天。VM 与 VictoriaLogs 的保留时间分别由中间件配置。错误归档包含原始异常信息，请限制管理库及日志的访问权限。

可设置 `DATATRACE_TEST_MYSQL_DSN` 运行 `go test ./services -run TestBI -v`。集成测试会创建随机命名的临时数据库并在结束时清理，需使用隔离测试实例。

## VictoriaMetrics 中间件监控

`/system/middleware` 每 10 秒读取中间件状态。后端从 `vm_url` 下的 `/health`、`/metrics`、`/api/v1/targets` 和 `/api/v1/status/tsdb` 读取单机实例信息，缓存 8 秒。磁盘可用空间低至 10%、达到只读阈值、目标异常或缺少 DataTrace 采集任务时会在页面提示。累计失败次数从 VM 进程启动时计算。

`GET /api/v1/system/vm/history` 支持 `range` 取 `15m`、`1h`、`6h`、`24h`、`7d`。性能历史需要在 VM 的 `scrape_configs` 下追加自身采集任务。以下示例使用本机调试端口，部署时替换为采集进程可访问的 VM 实例地址。

```yaml
  - job_name: datatrace-vm
    scrape_interval: 5s
    static_configs:
      - targets: ['127.0.0.1:18428']
    metric_relabel_configs:
      - action: keep
        source_labels: [__name__]
        regex: 'vm_rows_added_to_storage_total|vm_http_requests_total|vm_request_duration_seconds_(sum|count)|process_cpu_seconds_total|process_resident_memory_bytes|process_io_storage_(read|written)_bytes_total'
```
