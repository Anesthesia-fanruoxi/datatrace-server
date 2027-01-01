# DataTrace 文档

## 当前实现与运维

- [运行架构与上线检查](architecture/运行架构.md) — 状态归属、故障边界和验收要求
- [单机 Compose](compose.md) — 部署、升级、安全、日志和重启
- [开发中间件](middleware-dev.md) — 仅在受限开发网络使用
- [增量运行说明](incremental-operations.md) — 断点、变更、补数和容量
- [接口清单](../README.md) · [问题排查](问题排查指南.md) · [技术规范](architecture/技术规范.md)
- [测试用例](测试用例.md) — 按设计文档整理的测试场景、P0 冒烟清单与自动化回归基线
- [测试用例：增量 DDL / 在线调整 / 部分列](测试用例-增量DDL与在线调整.md) — DDL 同步、在线加表改表、部分列场景与 2027-01-01 实测记录
- [测试自动化方案](测试自动化方案.md) — 接口驱动 + vlogs/VM/指标观测断言，Python 套件在 `tests/apitest/`

## 设计方案

[Kafka 增量缓冲](architecture/Kafka.md) 已作为可选增量通道接入；未配置或 broker 不可用时自动降级为直连 Binlog。其他早期架构、功能设计和重构记录保留用于追溯，不能作为部署配置或验收依据。

## 历史设计索引

- [后端架构](architecture/后端架构.md) · [前端架构](architecture/前端架构.md) · [前后端通讯](architecture/前后端通讯.md)
- [数据库设计](architecture/数据库设计.md) · [数据交换框架](architecture/数据交换框架设计.md) · [功能设计目录](features/)
