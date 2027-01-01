"""日志与可观测性用例（LOG）。"""
from runner import case
from ctx import Ctx


def _failed_task(c: Ctx, tag: str):
    """制造一个必然失败的任务（增量 + structure_only），用于验证原始错误日志与日志查询。"""
    src_db = c.new_db(f"{tag}_src")
    c.seed_table(src_db, "items", "id INT PRIMARY KEY, name VARCHAR(32)", [(1, "a")])
    src = c.create_ds(f"{tag}-src", role="source")
    dst = c.create_ds(f"{tag}-dst", role="target")
    task = c.create_task(
        tag,
        source_id=src["id"],
        targets=[{
            "target_id": dst["id"],
            "database_mappings": [{
                "source_db": src_db,
                "target_db": c.db_name(f"{tag}_dst"),
                "tables": [{"source_table": "items", "target_table": "items", "selected": True}],
            }],
        }],
        mode="full_incremental",
        sync_config={"error_strategy": "stop", "table_exists_strategy": "drop", "sync_structure_only": True},
    )
    c.start_task(task["id"])
    c.wait_status(task["id"], {"failed"}, timeout=60)
    c.wait_log(task["id"], category="error", level="error", timeout=30)
    return task


@case("LOG-02", "P0", "任务错误日志保留完整原文，不出现脱敏占位")
def log_02(c: Ctx):
    task = _failed_task(c, "log02")
    hits = c.find_logs(task["id"], category="error", level="error")
    c.check(hits, "失败任务应写入 error 级日志")
    raw = hits[-1].get("message") or ""
    c.note("error_log", raw)
    c.check("增量初始化要求完整基线，请使用 DROP、TRUNCATE 或 DELETE" in raw,
            "错误日志应包含完整原始原因", raw)
    c.check("已隐藏" not in raw, "错误日志不应被脱敏", raw)
    # 所有任务日志均不得出现脱敏占位
    all_msgs = [r.get("message") or "" for r in c.task_logs(task["id"])]
    c.check(not any("已隐藏" in m for m in all_msgs), "任务日志中仍存在脱敏占位", all_msgs[-5:])


@case("LOG-04", "P0", "日志查询过滤（task_id/level/kind/q）与非法时间范围拒绝")
def log_04(c: Ctx):
    task = _failed_task(c, "log04")
    tid = task["id"]

    rows = c.system_logs(task_id=tid, limit=200)
    c.check(rows, "应能通过 /system/logs 查询到任务日志", rows)
    c.check(all(r.get("task_id") == tid for r in rows), "task_id 过滤失效", rows[:3])
    c.check(any("_msg" in r and "level" in r for r in rows), "日志字段应包含 _msg/level", rows[0])

    errs = c.system_logs(task_id=tid, level="error", limit=50)
    c.check(errs, "level=error 应命中失败日志")
    c.check(all(r.get("level") == "error" for r in errs), "level 过滤失效", errs[:3])
    c.check(any("增量初始化要求完整基线" in (r.get("_msg") or "") for r in errs),
            "error 日志应包含原始错误文案", errs)

    task_rows = c.system_logs(task_id=tid, kind="task", limit=50)
    c.check(task_rows and all(r.get("kind") == "task" for r in task_rows), "kind=task 过滤失效", task_rows[:2])

    hits = c.system_logs(task_id=tid, q="增量初始化", limit=20)
    c.check(hits and all("增量初始化" in (r.get("_msg") or "") for r in hits), "q 子串过滤应命中", hits)
    c.note("q_hits", len(hits))

    miss = c.system_logs(task_id=tid, q="不存在的关键字-xyz-000", limit=20)
    c.check(miss == [], "无匹配关键字应返回空结果", miss)

    # 非法时间范围（from >= to）应返回 400 参数错误
    st, body = c.api.get("/system/logs", params={"from": 2000, "to": 1000}, allow_error=True)
    c.check(st == 400 or body.get("code") == 400, "from>=to 应返回 400", {"status": st, "body": body})
    msg = body.get("message") or ""
    c.check("参数" in msg or "范围" in msg, "400 错误信息应说明是日志查询参数问题", body)
    c.note("invalid_range", {"status": st, "message": msg})
    # 超出 31 天的时间窗同样拒绝
    now_ms = int(__import__("time").time() * 1000)
    st2, body2 = c.api.get("/system/logs", params={"from": now_ms - 40 * 86400000, "to": now_ms}, allow_error=True)
    c.check(st2 == 400 or body2.get("code") == 400, "超过 31 天应返回 400", {"status": st2, "body": body2})
