# 测试用例：增量 DDL、在线调整与部分列同步

> 日期：2027-01-01  
> 依据：`services/sync_ddl.go`（直连增量 DDL 处理）、`services/incremental_live.go`（在线调整）、`services/incremental_consumer_mapper.go`（字段投影）、`services/incremental_consumer_event_handler.go`（行应用）、`docs/incremental-operations.md`、`docs/architecture/Kafka.md`。  
> 配套：[测试用例](测试用例.md)（INCR-12~15、INCR-19）、[测试自动化方案](测试自动化方案.md)

## 0. 当前实现口径（写用例前先对齐）

| 能力 | 直连 Binlog | Kafka 通道 | 说明 |
|---|---|---|---|
| 单列 `ALTER TABLE ... ADD COLUMN` | 支持（仅同步所选字段时：新列不在所选字段内则跳过） | **不支持**（生产者只转发 ROW 行事件与提交边界，不转发 DDL） | 复合 ALTER 一律拒绝 |
| 单列 `ALTER TABLE ... MODIFY COLUMN` | 支持（同上，未选字段跳过） | **不支持** | |
| `TRUNCATE TABLE` | 支持：目标表按 `DELETE FROM` 清空，和断点同事务提交 | **不支持** | 其它 DDL 见下 |
| 其他 ALTER（DROP/CHANGE/RENAME/ADD INDEX…） | 报错停止推进：「仅自动同步 ADD COLUMN 和 MODIFY COLUMN，其余 ALTER 需要重新建立基线」 | **不支持** | |
| 同一语句多子句 ALTER | 报错：「复合 ALTER 需要重新核对表结构」 | **不支持** | |
| CREATE / DROP / RENAME 映射表 | 报错：「映射表发生不支持的 DDL …，已停止推进位点」 | **不支持** | 新表用在线调整或重建基线 |
| 未映射表的 DDL | 忽略，不影响任务 | 忽略 | |
| 增量中加表/删表/改字段映射 | 支持在线调整（`POST /tasks/:id/online`） | 同左（配置层面） | 需 `expected_plan` 匹配；同步策略不可改 |
| 全量/增量只同步部分列 | 支持：`tables[].columns` 非空时只建/写所选列与引用它们的索引 | 同左 | 更新未选列时的行为需要验证 |

> 重要约束：源库必须开启 `log_bin` 且 `binlog_format=ROW`、`binlog_row_image=FULL`；`192.168.7.3`、`192.168.7.4` 当前 `log_bin=OFF`，只能作为全量目标/全量源；增量相关用例需使用开启 binlog 的源（如 `192.168.6.2:3306` 或 `127.0.0.1:23306`）。

## 1. 观测与判定方法

- 任务状态/步骤/表状态：`GET /api/v1/tasks/:id`、`/tasks/:id/step-status`、`/tasks/:id/table-status`、`/tasks/id/progress`。
- 任务日志：`GET /api/v1/tasks/:id/logs` 或 `GET /api/v1/system/logs?task_id=`；重点看 `category=incremental|error|warn`。DDL 失败会先出现 4 次「从已提交事务重试」，随后任务 `failed`；日志原文不再脱敏。
- 在线调整进度：`GET /api/v1/tasks/live-status`，返回 `{task_id: {phase: backfill|catchup|normal|failed, table, rows, total, error, ...}}`；成功日志：「正在补数 <db>.<table>」「在线配置已生效，新增表从各自快照位点追赶增量，移除表保留数据」。
- 表结构：`information_schema.COLUMNS` 对比源/目标列名、类型、顺序、可空；`information_schema.STATISTICS` 对比索引。
- 数据：`SELECT * ORDER BY 主键` 逐行比对；无主键表按全列排序比对（或计数 + 抽样）。
- 断点：目标库 `_datatrace_checkpoint`（`bin_file/bin_pos/gtid/kafka_offset/plan`），确认失败后位点未越过出错的 DDL。

## 2. 增量 DDL 自动同步（DDL）

前提：`full_incremental` 任务已建立基线并处于 `current_step=incremental`、`status=running`；源表被映射；下述「映射全列」表示 `columns=[]`，「部分列」表示 `columns` 非空。

| 编号 | 优先级 | 场景/前置 | 操作步骤 | 预期结果 |
|---|---|---|---|---|
| DDL-01 | P0 | 映射全列；任务增量中 | 源库执行单列 `ALTER TABLE t ADD COLUMN tag VARCHAR(16) NOT NULL DEFAULT ''` → 等待数秒 → 向 t 插入/更新一行（带 tag） | 目标表出现 `tag` 列（默认值/类型一致）；后续 INSERT/UPDATE 的 tag 正确同步；任务保持 running；日志出现对应 DDL 处理事件（无 error） |
| DDL-02 | P0 | 只选了部分列（如 id,name，未选 tag）；任务增量中 | 源库 `ADD COLUMN tag ...` → 源库插入/更新一行 | 目标表**不**新增 tag 列；目标任务继续运行；后续仅所选列的变更正常同步；新增列不触发报错 |
| DDL-03 | P1 | 映射全列；任务增量中 | 源库 `ALTER TABLE t MODIFY COLUMN name VARCHAR(128) NOT NULL`（扩大长度/改可空性，数据合法）→ 写入新数据（长度在旧/新范围内） | 目标列类型/长度/可空性同步修改；已有数据保留；新写入数据同步成功 |
| DDL-04 | P1 | 部分列且选中的列被 MODIFY | 源库 `MODIFY COLUMN name VARCHAR(128)`（name 在所选列中） | 目标 `name` 列被修改；任务正常 |
| DDL-05 | P1 | 部分列且未选中的列被 MODIFY | 源库 `MODIFY COLUMN amount BIGINT`（amount 不在所选列中） | 目标表结构不变；任务正常；后续所选列 DML 同步 |
| DDL-06 | P0 | 映射全列；任务增量中 | 源库 `TRUNCATE TABLE t` → 再插入两行 | 目标表清空（旧数据消失），随后两行同步成功；断点推进到 TRUNCATE 之后；任务 running |
| DDL-07 | P1 | 映射全列；任务增量中 | 源库一条语句做两个子句：`ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT` | 任务失败（重试 4 次后 `failed`），日志原文含「复合 ALTER 需要重新核对表结构」；断点停在 DDL 之前；目标表结构未变 |
| DDL-08 | P1 | 映射全列；任务增量中 | 源库 `ALTER TABLE t DROP COLUMN tag` | 任务失败，日志含「仅自动同步 ADD COLUMN 和 MODIFY COLUMN，其余 ALTER 需要重新建立基线」；断点未越过该 DDL；目标表未删列 |
| DDL-09 | P2 | 映射全列；任务增量中 | 源库 `ALTER TABLE t RENAME COLUMN name TO title` 或 `ADD INDEX idx_name(name)` | 同上被拒绝并失败（属于未支持的 ALTER） |
| DDL-10 | P1 | 任务增量中 | 源库对未映射表 u 执行 `CREATE/ALTER/TRUNCATE/DROP` → 再对映射表 t 正常 DML | 任务不受影响继续 running；u 的变化不同步；t 的 DML 正常 |
| DDL-11 | P1 | 映射表 t；任务增量中 | 源库对 t 执行 `CREATE TABLE`/`DROP TABLE`/`RENAME TABLE` 等非 ALTER/TRUNCATE 的 DDL（如 `DROP TABLE t`） | 任务失败，日志含「映射表发生不支持的 DDL」；断点停在之前；目标表数据仍保留 |
| DDL-12 | P1 | 任务运行中 | 源库 `CREATE TABLE new_t ...`（未映射）→ 通过在线调整把 new_t 加入任务（见 ONLINE-02） | DDL 本身不影响任务；加入后按在线调整规则补数并同步 |
| DDL-13 | P1 | 任务已停止；目标表与源表当前一致 | 停止期间源库执行 `ADD COLUMN`（单列）→ 启动任务 | 启动后从断点续读 binlog，自动把该 ADD COLUMN 应用到目标表，随后 DML 正常（验证 DDL 在停止期间发生也能补偿） |
| DDL-14 | P1 | 任务增量中；`error_strategy=skip` | 源库执行不支持的 ALTER（如 DROP COLUMN） | DDL 错误不走 skip 逻辑：任务仍失败并保留断点，日志明确报错（确认 skip 不会跳过 DDL） |
| DDL-15 | P1 | 任务增量中；Kafka `healthy`（走 Kafka 通道） | 源库对映射表 `ADD COLUMN` → 再插入/更新一行 | **当前不支持**：目标表不会自动加列；观察后续 DML 是报错失败还是数据不一致；记录实际表现（预期按「Kafka 不支持 DDL」文档口径记录为已知限制，并确认不会静默错误写入） |
| DDL-16 | P1 | 同 DDL-15，改为 `TRUNCATE TABLE` | 源库 TRUNCATE 映射表 → 再插入 | 当前 Kafka 通道不转发 DDL：目标不会被清空，后续插入可能与目标残留数据叠加；记录实际表现（预期为已知限制，需在文档/界面提示） |
| DDL-17 | P2 | 映射表含复合主键/唯一键、部分列映射 | 源库单列 `ADD COLUMN` 后写入，再 `MODIFY` 该列类型 | 与 DDL-01/03 行为一致；目标索引按规则保留/过滤 |
| DDL-18 | P2 | 源表无主键 | 单列 ADD COLUMN / MODIFY / TRUNCATE | 与有主键表行为一致（验证无主键表的 DDL 路径） |

## 3. 在线调整（增量运行中改映射/增删表/改字段）

前提：`full_incremental` 任务处于 `running` + `incremental`，`expected_plan` 取 `GET /tasks/:id` 的 `mapping_version`，请求体 `{"expected_plan": "...", "config": <完整 TaskConfig>}`；`preview=true` 只校验不落地。

| 编号 | 优先级 | 场景/前置 | 操作步骤 | 预期结果 |
|---|---|---|---|---|
| ONLINE-01 | P0 | 任务增量中 | `POST /tasks/:id/online?preview=true`，配置新增一张源表 T2 | 返回 200 `{"accepted": false}`；任务配置不变、目标不建新表、无任务日志「开始在线调整」；目标表已存在/含外键等预检错误能在 preview 阶段返回 |
| ONLINE-02 | P0 | 任务增量中；源库已有表 T2 及数据 | 提交在线调整（新增 T2 映射到目标新表）→ 轮询 `/tasks/live-status` → 向 T2 写入/更新/删除 | 期间 `live-status` phase=`backfill`→`catchup`→`normal`；日志有「正在补数 <db>.T2」「在线配置已生效…」；T2 的基线数据完整；提交后 T2 的新 DML 同步到目标；旧表 T 继续同步（验证不中断） |
| ONLINE-03 | P1 | 任务增量中；一次新增 T2、T3 两张表 | 提交调整 → 轮询 → 分别写入 T2、T3 | 两表都补数完成并追平；`live-status.tables/completed` 正确；两表新 DML 均同步 |
| ONLINE-04 | P1 | 已同步 T、T2；任务增量中 | 在线调整移除 T2（配置里去掉 T2）→ 提交 → 向源 T2 写一行 → 向 T 写一行 | 日志显示配置已生效；目标 T2 数据保留；源 T2 后续变更不再同步；T 继续正常同步 |
| ONLINE-05 | P1 | 任务增量中；已同步 T（全列） | 调整把 T 的 `columns` 改为 `["id","name"]`，**不**指定新 target_table | 请求被拒（400），提示「修改 <db>.T 字段请指定新目标表名」；任务配置不变 |
| ONLINE-06 | P1 | 同上 | 把 T 的 `columns` 改为 `["id","name"]`，并把 `target_table` 指定为新表名 `T_proj` | 提交成功；后台建 `T_proj` 并只写所选列、补数+追平；原目标表 `T` 保留；配置改指 `T_proj`；之后 T 的 INSERT/UPDATE/DELETE 只作用于 `T_proj` |
| ONLINE-07 | P1 | 任务增量中 | 新增表 Tnew 映射到目标已存在的表名 | 拒绝并提示「目标 ... 的 ... 已存在，请指定新表名」；不破坏已有目标表 |
| ONLINE-08 | P1 | 任务增量中；源表 Tfk 含外键 | 在线新增 Tfk | 拒绝并提示「在线补数不支持含外键的表 ...」 |
| ONLINE-09 | P1 | 任务增量中 | 用旧的/错误的 `expected_plan` 提交在线调整 | 拒绝并提示「任务状态或映射已变化，请刷新后再调整」 |
| ONLINE-10 | P1 | 任务增量中 | 在线调整请求里修改 `mode`、`source_id`，或修改 `sync_config`/`runtime`（如把 error_strategy 改成 skip、batch_size 改值） | 拒绝并提示「在线调整只能修改任务名称、目标和库表映射，请保留原同步策略」 |
| ONLINE-11 | P2 | 任务未运行 / 处于 full 阶段 / 非增量任务 | 调用 `POST /tasks/:id/online` | 拒绝并提示「仅正在监听增量的任务支持在线调整」 |
| ONLINE-12 | P2 | 正在执行一次在线调整（phase=backfill 或 catchup） | 再次提交在线调整 | 拒绝并提示「当前任务正在调整，请稍后刷新」或「新增表还在追赶增量，请稍后再调整」 |
| ONLINE-13 | P1 | 在线新增表补数进行期间 | 持续对已同步表 T 做 INSERT/UPDATE/DELETE | 原表数据不丢、不重复；在线调整完成后 T 与源一致 |
| ONLINE-14 | P2 | 在线调整成功后再调整（保留目标空表改名/移除原库映射） | 在线调整移除 T 后，再把 T 重新加入（指定新目标表名） | 需指定空闲目标表名；重新补数后恢复同步；旧目标数据保留 |
| ONLINE-15 | P1 | 在线调整新增 T2（全列）带部分列 | 新增 T2 时 `columns=["id","name"]` | 目标新表只包含所选列；补数与后续增量只写所选列 |

## 4. 部分列同步（COLS，全量与增量）

| 编号 | 优先级 | 场景/前置 | 操作步骤 | 预期结果 |
|---|---|---|---|---|
| COLS-01 | P0 | 源表 `id INT PK, name VARCHAR, amount INT, note TEXT`，目标空 | 建 `full` 任务，映射 `columns=["id","name"]`，启动 | 目标表只有 id、name 两列（索引按规则过滤，引用未选列的索引不建）；数据逐行一致（仅所选列）；任务 completed |
| COLS-02 | P1 | 同 COLS-01 | 全量后核对源/目标表结构 | 列顺序与所选列一致；主键若包含在所选列中则保留；未选列不存在 |
| COLS-03 | P0 | `full_incremental`，映射 `columns=["id","name"]`，任务增量中 | 源库：① INSERT 新行（全列）② UPDATE 修改 name ③ UPDATE 只修改未选列 amount ④ DELETE 一行 | ①目标出现新行（仅 id,name）②目标 name 更新③**重点验证**：未选列变更时目标行不应报错/不应导致任务失败（若报 ConflictError 则记录缺陷）④目标行删除 |
| COLS-04 | P1 | 同 COLS-03 | 源库 UPDATE 把所选列改回相同值（无实际变化） | 目标不报 ConflictError；任务继续（验证 0 rows affected 的处理） |
| COLS-05 | P1 | 源表主键**不在**所选列中（如只选 `name,amount`） | 建 `full`/`full_incremental` 任务并启动→写 DML | 记录实际行为：是否允许建任务/目标表是否无主键/UPDATE/DELETE 能否用所有投影列定位到唯一行（重复值时应报冲突或跳过）；预期结果按当前实现给出并记录风险 |
| COLS-06 | P1 | 部分列任务增量中 | 源表 `ADD COLUMN`（未选列）→ 修改所选列 | 新列被跳过（见 DDL-02）；所选列变更同步正常 |
| COLS-07 | P2 | 部分列包含联合主键的一部分 | 运行全量+增量增删改 | 目标索引/主键按 filterDDLColumns 规则过滤；UPDATE/DELETE 定位行准确，不误删多行 |
| COLS-08 | P1 | 多目标任务：目标 A 全列、目标 B 部分列 | 全量+增量写入 | 两个目标各自按自身映射建表与同步，互不干扰 |

## 5. 增量中修改参数（PARAM）

| 编号 | 优先级 | 场景/前置 | 操作步骤 | 预期结果 |
|---|---|---|---|---|
| PARAM-01 | P1 | 任务增量中 | `PUT /tasks/:id` 直接把 `mode`/`source_id`/`sync_config` 改掉 | 走在线调整校验：拒绝并提示只能修改名称、目标和库表映射；任务与配置不变 |
| PARAM-02 | P1 | 任务增量中 | 通过在线调整把任务 `name` 改为新名称 | 允许，名称更新，运行与数据不受影响 |
| PARAM-03 | P1 | 任务已停止且有断点 | 修改任务配置（映射变化）后启动 | 拒绝：提示「源库或映射已变更，旧断点不适用，请先执行全量任务建立新基线」 |
| PARAM-04 | P1 | 任务已停止且有断点 | 只修改 `runtime.batch_size/workers`（映射不变）后启动 | 从原断点续传（批大小/并发变更不改变映射版本）；任务恢复正常 |
| PARAM-05 | P2 | 任务已停止且有断点 | 修改 `sync_config.error_strategy`（stop→skip）后启动 | 记录实际行为：是否允许续传、是否按新策略执行；确认不误改已提交断点与目标数据 |
| PARAM-06 | P2 | 任务运行中 | 尝试把 `runtime.batch_size` 调大（在线或更新接口） | 被拒绝（在线调整只允许名称/目标/映射）；停止后修改需按 PARAM-04 验证 |

## 6. 组合与边界（COMBO）

| 编号 | 优先级 | 场景 | 步骤 | 预期 |
|---|---|---|---|---|
| COMBO-01 | P1 | 部分列 + 在线新增表 | 运行中部分列任务新增一张表并选部分列 | 新表在目标按所选列建表补数；原表继续 |
| COMBO-02 | P1 | 在线调整 + 期间源 DDL | 提交新增表补数期间，源库对旧表执行单列 ADD COLUMN | 旧表 DDL 正常应用（直连模式）；新增表补数完成后追上；两者不互相阻塞（若实现上串行，记录实际顺序） |
| COMBO-03 | P2 | 多目标 + DDL | 一次 `ADD COLUMN` 对两个目标生效 | 两个目标都执行同样 DDL；若一个目标失败，记录各自断点与任务状态 |
| COMBO-04 | P2 | 空表 / 仅一行表 / 大字段（TEXT/BLOB/JSON/DATETIME(6)）的 ADD/MODIFY/TRUNCATE | 按 DDL-01/03/06 执行 | 结构/数据一致；特殊类型不丢精度 |
| COMBO-05 | P2 | 增量中 DDL 后立刻 kill 后端并重启 | 执行 ADD COLUMN 后马上 kill -9，再启动 | 重启后从断点恢复：DDL 要么已应用要么重放后应用一次；不出现重复加列报错（`Duplicate column` 场景需记录并说明手动处理方式） |

## 7. P0 冒烟清单（本文件相关）

1. DDL-01（全列 ADD COLUMN）、DDL-02（部分列跳过新列）、DDL-06（TRUNCATE）、DDL-07/08（不支持 DDL 失败并停位点）
2. ONLINE-01（预览）、ONLINE-02（新增表在线补数+追平）、ONLINE-06（改字段需新表名）、ONLINE-10（禁止改同步策略）
3. COLS-01（全量部分列）、COLS-03（增量部分列含未选列更新）
4. DDL-15/16（Kafka 模式下 DDL 的实际表现，确认不静默错写）

## 8. 实测记录（2027-01-01）

环境：`192.168.7.3` / `192.168.7.4` 为 MySQL 9.7.4（`log_bin=OFF`、`gtid_mode=ON`）；`192.168.6.2` 为 MySQL 8.0.27（`log_bin=ON`、`ROW/FULL`）；应用服务 Kafka `healthy`，新启动的增量任务默认走 Kafka 通道。

保留任务：**`7.3→7.4 全量同步验证`**（id `044d7cf2-9a3d-43dd-9da7-2e81944b2b5b`，`full`/`completed`），源 `dt_verify_src`（7.3）→ 目标 `dt_verify_dst`（7.4），映射 `items`（全列）、`orders2`→`orders2_proj`（仅 `id,item_id,qty`）、`no_pk`（无主键）、`empty_t`（空表）。

### 8.1 7.3 → 7.4 全量场景：符合预期

- 目标库不存在时自动创建；`drop` 首次同步成功，源/目标逐行一致。
- 部分列 `orders2_proj` 仅建/写入 `id,item_id,qty` 三列，值正确；无主键表、空表（0 行）均正常。
- 策略切换重跑：`truncate`、`delete`、`structure_only` 全部成功（structure_only 后表存在且 0 行），改回 `drop` 后恢复一致。
- `append` 策略：在目标已存在相同主键数据的表上因唯一键冲突失败（任务 `failed`，日志 `批量插入失败: Error 1062 (23000): Duplicate entry '3' for key 'items.PRIMARY'`），符合主键冲突语义；`append` 适合空目标或配合 `skip` 策略。
- `7.3` 作为增量源（`full_incremental`）：启动后立即失败，错误「无法读取 Binlog 位点，请检查 log_bin 和复制权限」——`7.3/7.4` 当前 `log_bin=OFF`，作为增量源前需开启 binlog；增量场景因此改用 `192.168.6.2` 作源、`7.4` 作目标验证。

### 8.2 增量与在线调整（6.2 → 7.4，Kafka 模式）：符合预期

- **部分列增量**（映射 `id,name`）：目标只含所选列；INSERT 全列、UPDATE 所选列、DELETE 均同步正确；UPDATE 未选列（`amount`）目标任务保持 `running`、无 error、目标数据不变；UPDATE 所选列为相同值也不报 ConflictError（目标连接开启 `clientFoundRows` 语义）。
- **在线调整**：
  - `preview` 返回 `accepted=false`，不建目标表、不改配置；
  - 新增 `t_new`：提交后 `live-status` 由补数转为 `normal`（tables=1, completed=1, rows=3），目标数据与源一致；随后 `t_new`、原 `t_keep` 的写入都正常同步；
  - 改字段未指定新目标表名：400「修改 apitest_inc_src.t_keep 字段请指定新目标表名」；
  - 改字段并指定新表 `t_keep_proj`：成功，新表仅 `id,name` 且补数完成；旧目标 `t_keep` 保留；配置改为指向新表，后续 DML 只写新表；
  - 移除 `t_new`：目标数据保留，后续源写入不再同步，其余表继续同步；
  - 修改 `sync_config`：400「在线调整只能修改任务名称、目标和库表映射，请保留原同步策略」；
  - `expected_plan` 不匹配：400「任务状态或映射已变化，请刷新后再调整」；
  - 新增表目标已存在：400「目标 ... 的 `db`.`table` 已存在，请指定新表名」；
  - 新增含外键表：400「在线补数不支持含外键的表」；
  - 仅改名：成功。
  - 日志出现「开始在线调整，原表继续同步」「正在补数 <db>.<table>」「在线配置已生效，新增表从各自快照位点追赶增量，移除表保留数据」。

### 8.3 DDL 同步（当前 Kafka 模式）：与设计口径一致，但与「自动同步 DDL」预期存在差距

- **ADD COLUMN（单列）**：源库执行后目标表不自动加列（`tag` 未出现）；随后源库 INSERT 带新列的数据 → 任务 **failed**，错误日志原文：`apitest_inc_dst.t_ddl: 批量插入失败 (offset=0): Error 1054 (42S22): Unknown column 'tag' in 'field list'`。
- **TRUNCATE TABLE**：源库清空后目标表仍保留旧数据，任务保持 `running`；之后源库新写入仅追加到目标，导致目标出现「旧数据 + 新数据」的**静默分叉**（实测目标 2 行旧数据 + 1 行新数据，源仅 1 行）。
- **结论**：当前部署 Kafka 正常，增量默认走 Kafka 通道；Kafka 生产者只转发 ROW 行事件与提交位点，不转发 DDL（`kafka_pipeline.go` 无 `OnDDL`），因此**Kafka 模式下 DDL 同步实际不可用**：ADD/MODIFY 会在后续 DML 暴露为任务失败，TRUNCATE 会静默分叉。
- **直连模式**（Kafka 未配置/不可用时）代码实现了有限 DDL（`services/sync_ddl.go`）：单列 ADD COLUMN、单列 MODIFY COLUMN、TRUNCATE TABLE 自动应用到目标；复合 ALTER 与其他 ALTER/DDL 报错停止推进。该路径当前环境（Kafka healthy）无法通过 API 触发，现有覆盖来自 Go 回归测试 `TestMySQLSync`（ADD COLUMN + TRUNCATE）；本次未在 API 级实测，待 Kafka 不可用或独立实例时补测 DDL-01~14。
