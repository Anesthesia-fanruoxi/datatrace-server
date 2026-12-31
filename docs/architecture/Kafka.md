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
消费端（每个目标分组独立）：缓冲 row 记录，遇到 commit 记录时在目标库单个事务内
      应用行变更 + 写 _datatrace_checkpoint（binlog 位点/GTID + kafka_offset）
      │  提交成功后更新内存消费位点；重启时以断点表为准
      ▼
目标 MySQL
```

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
```

- 后台每 10 秒探测一次 broker：`healthy` 时新启动/恢复的增量任务自动走 Kafka；`unhealthy`/`disabled` 时自动回退直连 Binlog（任务日志会记录「Kafka 不可用，降级为直连 Binlog 模式」）。
- 全量/在线调整的快照与补数逻辑不变，Kafka 只承载增量 CDC 消息。
- 中间件监控页「Kafka 数据流」实时展示：采集/消费进度、积压（offset 差）、最近消息摘要、topic 分区位点；接口 `GET /api/v1/system/kafka`。

## 运维要求

- 单节点 KRaft 仅用于开发/单机部署，与应用共享宿主机故障风险；跨节点容灾需独立故障域与多副本。
- 消息包含完整业务行，仅限 Docker 内网访问；不要对外暴露 broker 端口。
- Kafka 不可用期间改走直连；恢复后请确认当前任务通道，必要时重启任务切换到 Kafka。
- 监控页需关注：flows.lag 持续增长、Kafka 状态 unhealthy、topic 磁盘占用、保留期是否覆盖业务中断时长。
