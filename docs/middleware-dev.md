# 本地开发用中间件

MySQL 9.7.4.1 使用独立的 `metadata97` 卷。旧版 `metadata` 卷会保留，新库初始为空。已有 8.0 数据时请先停写并备份，按 8.0 → 8.4 LTS → 9.7 LTS 的路径迁移，保留原加密密钥。核对任务状态及目标断点后再启动后端。不要把 8.0 数据目录直接挂给 9.7。


服务器执行 `docker compose -f compose.middleware.yaml up -d`。启动 MySQL、VictoriaLogs，以及可选增量通道使用的 Kafka（KRaft 单节点，无 ZooKeeper）。Kafka 未配置或不可用时，增量任务自动降级为直连 Binlog。

开发版在服务器内网地址 192.168.7.2 发布 MySQL 13306、VictoriaLogs 19428 和 Kafka 29092。部署到其他主机时请同步调整 compose.middleware.yaml 与本地 config.yaml。请用访问控制规则将端口限制到开发机，尤其是未配置鉴权的日志接口和包含业务行的 Kafka broker。Kafka 数据保存在 `kafka-data` 卷，清理该卷会使未消费的增量缓冲失效。

在本地 config.yaml 中更新以下字段并保留原有 security.encryption_key 和 logging 配置。DATATRACE_VLOGS 环境变量优先于 vlogs。

```yaml
vlogs: http://192.168.7.2:19428
# 可选：VictoriaMetrics 指标地址，用于概览页写入操作 BI 面板；环境变量 DATATRACE_VM_URL 优先
metrics:
  vm_url: http://192.168.7.2:18428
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
明文密码仅供开发，首次创建空数据卷时生效。已有数据库沿用原密码，请勿删除数据卷。Kafka 留空 `brokers` 即禁用并直连 Binlog；Kafka 数据卷与源库 Binlog 保留期应覆盖最长中断与补数时间。VictoriaMetrics 为可选的指标采集与 BI 数据源：采集端暴露 Prometheus `/metrics`，由 VictoriaMetrics 抓取后供概览页写入统计面板或外部 BI 查询；未配置 `metrics.vm_url` 或不可用时仅该面板显示不可用，不影响同步功能。