# 本地开发用中间件

MySQL 9.7.4.1 使用独立的 `metadata97` 卷。旧版 `metadata` 卷会保留，新库初始为空。已有 8.0 数据时请先停写并备份，按 8.0 → 8.4 LTS → 9.7 LTS 的路径迁移，保留原加密密钥。核对任务状态及目标断点后再启动后端。不要把 8.0 数据目录直接挂给 9.7。


服务器执行 `docker compose -f compose.middleware.yaml up -d`。仅启动 MySQL 和 VictoriaLogs。

开发版在服务器内网地址 192.168.7.2 发布 MySQL 13306 和 VictoriaLogs 19428。部署到其他主机时请同步调整 compose.middleware.yaml 与本地 config.yaml。请用访问控制规则将端口限制到开发机，尤其是未配置鉴权的日志接口。

在本地 config.yaml 中更新以下字段并保留原有 security.encryption_key 和 logging 配置。DATATRACE_VLOGS 环境变量优先于 vlogs。

```yaml
vlogs: http://192.168.7.2:19428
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
redis:
  enabled: false
```

后端目录执行 `go run .`，前端目录执行 `npm run dev -- --host 127.0.0.1`。打开 http://127.0.0.1:3000/system/middleware 检查连接和日志。

明文密码仅供开发，首次创建空数据卷时生效。已有数据库沿用原密码，请勿删除数据卷。