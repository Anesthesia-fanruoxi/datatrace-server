# Kafka 增量缓冲（可选，已接入）

Kafka 作为可选的增量消息存储：Binlog 采集端写入 Kafka，消费端按目标分组读取并应用到目标库。
**未配置或不可用时自动降级为直连 Binlog 模式**，不影响全量、快照、日志中心等其它能力。

## 数据流

```text
源 MySQL Binlog ─ 每组一条复制连接（采集端）
      │  每条记录：kind=row（按目标映射投影后的行变更）/ kind=commit（事务提交标记：位点 + GTID）
      ▼
Kafka topic：<prefix>.<task短hash>.<group短hash>.<plan短hash>（1 分区，副本因子 1）
      │  同一分组单分区 → 保持源事务顺序
      ▼
消费端（每个目标分组独立）：按 commit 划分完整源事务，在目标库按批次
      应用行变更 + 写 _datatrace_checkpoint（binlog 位点/GTID + kafka_offset）
      │  提交成功后更新内存消费位点；重启时以断点表为准
      ▼
目标 MySQL
```

## 观察同步阻塞

在中间件监控页选择任务和分组。`GET /api/v1/system/pipeline` 返回活跃分组的累计值、最近 60 个完整秒的行数及近 10 个完整秒的调用耗时。分组重启时计数归零。P95 使用按 2 倍递增的微秒桶估算，短时故障还可查看当前执行时间及日志。诊断提示基于窗口速率、积压和耗时，仅作为排查线索。

|阶段|调用口径|
|---|---|
|capture|匹配路由的 Binlog 行事件解析，不含等待新事件|
|enqueue / produce / checkpoint|逐消息投递等待、逐批发送至 Kafka 确认、生产位点保存|
|poll / consume|拉取含空闲等待、逐消息 JSON 解码。消息数包含提交标记，行数只计业务行|
|apply|目标事务，含业务写入、位点、BI、提交和上报。重复事务不计入提交行数|
|sql / state / outbox / commit|业务 SQL、目标断点、BI outbox、提交，属于目标事务内部耗时|

阶段之间存在并行和嵌套关系，耗时不可相加推算端到端延迟。积压单位为消息，取本地已发布位点和最近拉取的高水位所示积压的较大值。重放会再次解析消息，不能仅用累计行数之差判断丢失。目标连接池统计可能由多个分组共享。

VictoriaMetrics 抓取 `/metrics` 后，可按 `task_id`、`target_id`、`group_id`、`mode` 和 `stage` 筛选。用下面三条查询分别检查各阶段行速率、每秒花在目标事务及子项的秒数、消息积压。窗口应覆盖多个抓取周期。

```promql
rate(datatrace_pipeline_rows_total{stage=~"capture|produce|consume|apply"}[1m])
rate(datatrace_pipeline_duration_seconds_total{stage=~"apply|sql|state|outbox|commit"}[1m])
datatrace_pipeline_lag_messages{mode="kafka"}
```

## 小事务批处理

每个分组按序收集消息，达到 512 条消息、约 512 KiB 或等待 5 ms 后批量发送。Kafka 确认整批成功后，采集端只保存最后一个完整事务的位点。新提交标记还携带前序位点和行数，消费端会检查缺口，并兼容旧消息。

默认合并一次拉取中同一源表、字段相同、提交时间戳相同的连续纯 INSERT 事务，支持单行和多行，每批最多 256 个事务、1024 行、512 KiB 行消息。目标库会同时看到这一批的变更。业务数据、BI 统计和批末断点一起提交。合并插入失败时先回滚，再按原始事务边界顺序处理。超限事务、混合事务、更新、删除和重放的重复事务单独处理，不拆分源事务。

如果下游需要逐个观察源事务，或依赖逐语句触发器、自增键分配等行为，请启用 `kafka.strict_transactions`。此开关只控制消费端合并，采集端仍批量发送。

## 有序并行 INSERT

默认关闭。在 `config.yaml` 的 `kafka` 下设置 `insert_workers: 4` 和 `parallel_target: shop.categories` 可为指定目标表启用。`insert_workers` 小于 2 时串行，最大 8；`strict_transactions: true` 优先。修改后重启服务。恢复串行时设置 `insert_workers: 1`，沿用原断点。

仅适用于结构稳定的单表分组。启动消费时检查 InnoDB、单列整数主键、无其他唯一索引、无自增列、无出站外键和触发器。当前实现要求账号能通过全局 TRIGGER 权限确认触发器可见性，连接池无硬上限。条件不符或无法确认时继续串行，无需为此授予额外权限。变更表结构前应停用并行并停止同步，变更后重新检查映射。

仅并行执行主键明确且互不重叠的合批 INSERT，主键值限定为 1 到 2147483647。工作协程不提交。消费协程按源顺序等待 SQL 完成，逐批写断点和 BI 并提交，再推进内存位点。遇到重叠键、混合操作、单个源事务或本次拉取结束时排空队列。SQL 失败时回滚尚未提交的队列再串行处理，提交结果不明确时停止本次消费并以持久断点为准。

开启时 Kafka 拉取最小数据量为 512 KiB，最大等待 20 ms，低流量场景需考虑额外等待。目标事务耗时含等待前序批次提交，并发时各批耗时重叠，窗口累计时间可能大于实际经过时间。

## 一致性约定

- **at-least-once + 事务位点去重**：Kafka offset 与业务写入在同一次目标库事务提交；重启按断点表续读。
  重复/重放的事务按源事务位点去重（非 GTID 比较 binlog 位点，GTID 模式用 GTID 集合包含关系），不会重复写入。
- **采集位点**：管理库 `cdc_producer_states` 记录每个 (task, group, plan) 已发布到的 binlog 位点；
  记录缺失时从目标断点表的基线位点开始采集，允许崩溃重发（由消费端去重）。
- **保留期**：Kafka 保留时间由 `kafka.retention_hours` 控制（默认 168 小时），应覆盖最长故障、补数时间并留余量；
  若目标断点对应的 offset 已被清理，任务会报错「Kafka 保留期不足…请重新建立基线」，不会静默跳数据。
- **DDL 不支持**：与直连模式一致，当前只同步 ROW 行变更。

## 配置与降级

`config.yaml`（`brokers` 为空则不启用）：

```yaml
kafka:
  brokers: ["127.0.0.1:29092"]   # 容器内网络用 kafka:9092
  topic_prefix: datatrace-cdc
  retention_hours: 168
  strict_transactions: false
```

- 后台每 10 秒探测一次 broker：`healthy` 时新启动/恢复的增量任务自动走 Kafka；`unhealthy`/`disabled` 时自动回退直连 Binlog（任务日志会记录「Kafka 不可用，降级为直连 Binlog 模式」）。
- 全量/在线调整的快照与补数逻辑不变，Kafka 只承载增量 CDC 消息。
- 中间件监控页「Kafka 数据流」实时展示：采集/消费进度、积压（offset 差）、最近消息摘要、topic 分区位点；接口 `GET /api/v1/system/kafka`。

## 运维要求

- 单节点 KRaft 仅用于开发/单机部署，与应用共享宿主机故障风险；跨节点容灾需独立故障域与多副本。
- 消息包含完整业务行，仅限 Docker 内网访问；不要对外暴露 broker 端口。
- Kafka 不可用期间改走直连；恢复后请确认当前任务通道，必要时重启任务切换到 Kafka。
- 监控页需关注：flows.lag 持续增长、Kafka 状态 unhealthy、topic 磁盘占用、保留期是否覆盖业务中断时长。
