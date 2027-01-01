"""全量同步、增量同步与 Kafka 通道用例（FULL / INCR / KAFKA）。"""
from runner import case, SkipCase
from ctx import Ctx

ITEMS_DDL = "id INT PRIMARY KEY, name VARCHAR(64), amount INT"
BASE_ROWS = [(1, "alpha", 10), (2, "beta", 20)]


def _create_task(c: Ctx, tag: str, src_ds, dst_ds, src_db: str, dst_db: str,
                 mode="full", strategy="drop", error_strategy="stop"):
    return c.create_task(
        tag,
        source_id=src_ds["id"],
        targets=[{
            "target_id": dst_ds["id"],
            "database_mappings": [{
                "source_db": src_db,
                "target_db": dst_db,
                "tables": [{"source_table": "items", "target_table": "items", "selected": True}],
            }],
        }],
        mode=mode,
        sync_config={"error_strategy": error_strategy, "table_exists_strategy": strategy},
    )


def _run_full_case(c: Ctx, tag: str, strategy: str, dst_stale):
    src_db = c.new_db(f"{tag}_src")
    dst_db = c.new_db(f"{tag}_dst")
    c.seed_table(src_db, "items", ITEMS_DDL, BASE_ROWS)
    c.seed_table(dst_db, "items", ITEMS_DDL, dst_stale)
    src_ds = c.create_ds(f"{tag}-src", role="source")
    dst_ds = c.create_ds(f"{tag}-dst", role="target")
    task = _create_task(c, tag, src_ds, dst_ds, src_db, dst_db, mode="full", strategy=strategy)
    c.start_task(task["id"])
    c.wait_status(task["id"], {"completed"}, timeout=c.s.full_timeout)
    c.wait_step(task["id"], "completed", "completed", timeout=30)
    c.wait_tables(task["id"], [f"{dst_ds['id']}/{dst_db}.items"], "completed", timeout=30)
    c.assert_rows_equal(src_db, dst_db, "items")
    c.wait_log(task["id"], category="validate", contains="全量同步完成", timeout=30)
    c.wait_log(task["id"], category="sync_data", contains="同步表 items 完成", timeout=30)
    return src_db, dst_db, task


@case("FULL-01", "P0", "全量同步 drop 策略：删除重建后源/目标逐行一致")
def full_01(c: Ctx):
    src_db, dst_db, task = _run_full_case(c, "full01", "drop", [(99, "stale", 1)])
    t = c.task(task["id"])
    c.check(t.get("full_sync_completed") is False or t.get("status") == "completed", "任务应完成", t)
    # 目标不应残留旧数据
    rows = c.rows(dst_db, "items")
    c.check(all(r.get("id") != 99 for r in rows), "drop 策略应清除旧数据", rows)
    c.note("done", {"task": task["id"], "rows": len(rows), "src_db": src_db, "dst_db": dst_db})


@case("FULL-02", "P0", "全量同步 truncate 策略：清空重建后源/目标一致")
def full_02(c: Ctx):
    _run_full_case(c, "full02", "truncate", [(99, "stale", 1)])


@case("FULL-03", "P0", "全量同步 delete 策略：逐行删除后重写且保留表结构")
def full_03(c: Ctx):
    _run_full_case(c, "full03", "delete", [(99, "stale", 1)])


def _start_incremental(c: Ctx, tag: str, rows=BASE_ROWS):
    src_db = c.new_db(f"{tag}_src")
    dst_db = c.new_db(f"{tag}_dst")
    c.seed_table(src_db, "items", ITEMS_DDL, rows)
    src_ds = c.create_ds(f"{tag}-src", role="source")
    dst_ds = c.create_ds(f"{tag}-dst", role="target")
    task = _create_task(c, tag, src_ds, dst_ds, src_db, dst_db,
                        mode="full_incremental", strategy="drop", error_strategy="stop")
    c.start_task(task["id"])
    return {"src_db": src_db, "dst_db": dst_db, "src_ds": src_ds, "dst_ds": dst_ds, "task": task}


def _wait_baseline(c: Ctx, fx: dict):
    tid = fx["task"]["id"]
    c.wait_log(tid, category="incremental", contains="全量校验完成", timeout=c.s.full_timeout)

    def ready():
        t = c.task(tid)
        return t if (t.get("current_step") == "incremental" and t.get("status") == "running") else None

    c.wait_until(ready, "任务进入 incremental 步骤", timeout=30)
    c.wait_step(tid, "incremental", "running", timeout=30)
    c.assert_rows_equal(fx["src_db"], fx["dst_db"], "items")
    return c.task(tid)


@case("INCR-01", "P0", "全量+增量任务：完成全量基线并建立事务断点进入增量")
def incr_01(c: Ctx):
    fx = _start_incremental(c, "incr01")
    t = _wait_baseline(c, fx)
    c.check(t.get("full_sync_completed") is True, "完成后 full_sync_completed 应为 true", t)
    c.check(t.get("current_step") == "incremental", "current_step 应为 incremental", t)
    c.check(t.get("is_running") is True, "任务应处于运行中", t)
    steps = c.api.get(f"/tasks/{fx['task']['id']}/step-status") or {}
    c.check(steps.get("sync_data") == "completed" and steps.get("incremental") == "running", "步骤状态应正确", steps)
    c.note("baseline", {"task": fx["task"]["id"], "step": steps})


@case("INCR-03", "P0", "增量同步：INSERT/UPDATE/DELETE 正确同步并推进事件统计与链路指标")
def incr_03(c: Ctx):
    fx = _start_incremental(c, "incr03")
    tid = fx["task"]["id"]
    _wait_baseline(c, fx)

    before = c.task(tid)
    before_total = int(before.get("incremental_events_total") or 0)
    pg_before = c.pipeline_group(tid) or {}
    apply_before = int((pg_before.get("stages") or {}).get("apply", {}).get("rows") or 0)
    kafka_status = (c.middleware().get("kafka") or {}).get("status")
    c.info(f"kafka 状态={kafka_status} 初始事件数={before_total} apply_rows={apply_before}")

    # 源库写入：新增、更新、删除
    c.db.insert(fx["src_db"], "items", {"id": 3, "name": "gamma", "amount": 30})
    c.db.update(fx["src_db"], "items", {"amount": 11}, "id=%s", (1,))
    c.db.delete(fx["src_db"], "items", "id=%s", (2,))

    # 数据真值：目标库追平源库
    expected = c.rows(fx["src_db"], "items")
    c.check([r["id"] for r in expected] == [1, 3] and expected[0]["amount"] == 11, "源库预期状态不符", expected)
    c.wait_until(lambda: c.rows(fx["dst_db"], "items") == expected,
                 "目标库追平源库（增量 3 次写入）", timeout=60)
    c.note("target_rows", c.rows(fx["dst_db"], "items"))

    # 任务事件统计
    def counters():
        t = c.task(tid)
        total = int(t.get("incremental_events_total") or 0)
        applied = int(t.get("incremental_events_applied") or 0)
        return t if total >= before_total + 3 and applied == total else None

    t = c.wait_until(counters, "增量事件计数追上已应用", timeout=30)
    c.note("task_counters", {k: t.get(k) for k in ("incremental_events_total", "incremental_events_applied", "incremental_lag")})

    # 日志中应出现状态/步进
    c.check(bool(c.find_logs(tid, category="incremental", contains="全量校验完成")), "缺少增量基线日志")

    # 链路与 Kafka 观测
    pg = c.wait_until(lambda: c.pipeline_group(tid), "链路分组出现", timeout=30)
    mode = pg.get("mode")
    c.note("pipeline_mode", mode)
    if kafka_status == "healthy":
        c.check(mode == "kafka", "Kafka 可用时增量应走 kafka 模式", pg)
        flow = c.wait_until(lambda: c.kafka_flow(tid), "Kafka flow 出现", timeout=20)

        def drained():
            f = c.kafka_flow(tid) or {}
            return f if (f.get("consumed_rows") or 0) >= 3 and int(f.get("lag") or 0) == 0 else None

        f = c.wait_until(drained, "Kafka 消费追平且 lag=0", timeout=30)
        c.check((f.get("produced") or 0) >= 6, "produced 消息数应包含 3 行 + 3 事务提交", f)
        c.note("kafka_flow", f)
        pg = c.pipeline_group(tid) or {}
        apply_after = int((pg.get("stages") or {}).get("apply", {}).get("rows") or 0)
        c.check(apply_after >= apply_before + 3, "链路 apply 行数应增长 3", {"before": apply_before, "after": apply_after})
    else:
        c.check(mode == "direct", "Kafka 不可用时应降级 direct", pg)
        c.wait_log(tid, category="warn", contains="Kafka 不可用", timeout=20)


@case("INCR-08", "P0", "停止任务期间写入源库，重新启动后从断点续传且无重复")
def incr_08(c: Ctx):
    fx = _start_incremental(c, "incr08")
    tid = fx["task"]["id"]
    _wait_baseline(c, fx)

    c.stop_task(tid)
    c.wait_status(tid, {"stopped"}, timeout=30)
    c.wait_until(lambda: c.task(tid).get("is_running") is False, "任务停止完成", timeout=15)
    c.note("stopped", c.task(tid).get("current_step"))

    # 停止期间源库变更
    c.db.insert(fx["src_db"], "items", {"id": 3, "name": "gamma", "amount": 30})
    c.db.update(fx["src_db"], "items", {"amount": 12}, "id=%s", (1,))
    c.db.delete(fx["src_db"], "items", "id=%s", (2,))

    c.start_task(tid)
    c.wait_log(tid, category="incremental", contains="从各目标已提交位点继续同步", timeout=60)
    expected = c.rows(fx["src_db"], "items")
    c.wait_until(lambda: c.rows(fx["dst_db"], "items") == expected,
                 "重启后续传追平源库", timeout=60)
    c.assert_rows_equal(fx["src_db"], fx["dst_db"], "items")
    t = c.task(tid)
    c.check(t.get("status") == "running" and t.get("current_step") == "incremental", "续传后任务应处于增量运行中", t)
    # 无重复：行数与主键集合与源一致（assert_rows_equal 已覆盖）


@case("KAFKA-04", "P0", "Kafka 数据流接口与链路监控：采集/消费/积压/主题状态")
def kafka_04(c: Ctx):
    mw = c.middleware()
    kafka = mw.get("kafka") or {}
    if kafka.get("status") != "healthy":
        raise SkipCase(f"当前 Kafka 状态为 {kafka.get('status')}，跳过 Kafka 通道用例")
    c.check(kafka.get("brokers"), "middleware 应返回 Kafka brokers", kafka)
    c.note("kafka_status", {k: kafka.get(k) for k in ("status", "brokers", "checked", "ping_ms", "prefix")})

    fx = _start_incremental(c, "kafka04")
    tid = fx["task"]["id"]
    _wait_baseline(c, fx)

    # 写入 1 行触发 Kafka 通道
    c.db.insert(fx["src_db"], "items", {"id": 3, "name": "gamma", "amount": 30})
    c.wait_until(lambda: c.rows(fx["dst_db"], "items") == c.rows(fx["src_db"], "items"), "目标库收到新增行", timeout=60)

    flow = c.wait_until(lambda: c.kafka_flow(tid), "Kafka flow 出现", timeout=20)

    def drained():
        f = c.kafka_flow(tid) or {}
        return f if (f.get("consumed_rows") or 0) >= 1 and int(f.get("lag") or 0) == 0 else None

    f = c.wait_until(drained, "Kafka flow lag 归零", timeout=30)
    for key in ("topic", "task_id", "target_id", "produced", "consumed", "lag", "produced_offset", "consumed_offset"):
        c.check(key in f, f"flow 缺少字段 {key}", f)
    c.check(f.get("topic", "").startswith("datatrace-cdc."), "topic 应带前缀", f)
    c.check(flow.get("produced", 0) >= 2, "1 次插入应产生行与提交消息", flow)
    c.note("flow", f)

    snap = c.kafka()
    c.check(snap.get("status") == "healthy" or snap.get("flows") is not None, "应返回 Kafka 快照", snap)
    c.check(isinstance(snap.get("flows"), list) and any(x.get("task_id") == tid for x in snap["flows"]), "flows 应包含当前任务", snap.get("flows"))
    c.check(isinstance(snap.get("recent"), list), "recent 应为列表")
    c.check(snap.get("prefix"), "应返回 topic 前缀", snap)

    pg = c.pipeline_group(tid) or {}
    c.check(pg.get("mode") == "kafka", "链路模式应为 kafka", pg)
    c.check("apply" in (pg.get("stages") or {}), "链路快照应包含 apply 阶段", pg.get("stages"))
    c.note("pipeline_group", {"mode": pg.get("mode"), "lag": pg.get("lag"), "stages": list((pg.get("stages") or {}).keys())})
