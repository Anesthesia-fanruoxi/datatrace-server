"""任务配置与生命周期用例（TASK）。"""
from runner import case
from ctx import Ctx


def _mapping(src_db, dst_db, table="items"):
    return [{
        "source_db": src_db,
        "target_db": dst_db,
        "tables": [{"source_table": table, "target_table": table, "selected": True}],
    }]


@case("TASK-01", "P0", "创建 full 任务并回显完整映射配置")
def task_01(c: Ctx):
    src_db = c.new_db("task01_src")
    c.seed_table(src_db, "items", "id INT PRIMARY KEY, name VARCHAR(32)", [(1, "a")])
    src = c.create_ds("task01-src", role="source")
    dst = c.create_ds("task01-dst", role="target")
    dst_db = c.db_name("task01_dst")
    task = c.create_task(
        "task01", source_id=src["id"],
        targets=[{"target_id": dst["id"], "database_mappings": _mapping(src_db, dst_db)}],
        mode="full", sync_config={"error_strategy": "stop", "table_exists_strategy": "drop"},
    )
    c.check(task.get("id"), "创建任务缺少 id", task)
    c.check(task.get("sync_mode") == "full", "模式应为 full", task)
    c.note("created_task", {k: task.get(k) for k in ("id", "name", "status", "sync_mode", "current_step")})

    config = c.api.get(f"/tasks/{task['id']}/config")
    targets = config.get("targets") or []
    c.check(len(targets) == 1 and targets[0].get("target_id") == dst["id"], "配置 targets 回显不一致", config)
    tables = targets[0]["database_mappings"][0]["tables"]
    c.check(tables[0].get("source_table") == "items" and tables[0].get("selected") is True, "表映射回显不一致", tables)
    c.check(config.get("sync_config", {}).get("table_exists_strategy") == "drop", "同步策略回显不一致", config)

    view = c.api.get(f"/tasks/{task['id']}/config-view")
    c.check(isinstance(view, dict) and view, "config-view 应返回非空对象", view)


@case("TASK-02", "P0", "创建多目标增量任务并回显各个目标的独立映射")
def task_02(c: Ctx):
    src_db = c.new_db("task02_src")
    c.seed_table(src_db, "items", "id INT PRIMARY KEY, name VARCHAR(32)", [(1, "a")])
    src = c.create_ds("task02-src", role="source")
    dst_a = c.create_ds("task02-dst-a", role="target")
    dst_b = c.create_ds("task02-dst-b", role="target")
    a_db, b_db = c.db_name("task02_dsta"), c.db_name("task02_dstb")
    task = c.create_task(
        "task02", source_id=src["id"],
        targets=[
            {"target_id": dst_a["id"], "database_mappings": _mapping(src_db, a_db, "items")},
            {"target_id": dst_b["id"], "database_mappings": _mapping(src_db, b_db, "items")},
        ],
        mode="incremental", sync_config={"error_strategy": "stop", "table_exists_strategy": "drop"},
    )
    config = c.api.get(f"/tasks/{task['id']}/config")
    targets = config.get("targets") or []
    ids = [t.get("target_id") for t in targets]
    c.check(ids == [dst_a["id"], dst_b["id"]], "应回显两个目标", ids)
    c.check(task.get("target_id") == dst_a["id"], "兼容 target_id 应为第一个目标", task)
    c.check(len(task.get("config", {}).get("targets", [])) == 2, "创建响应应包含两个目标配置", task)


@case("TASK-12", "P1", "增量模式 + 跳过数据（structure_only）启动被拒绝且保留原始错误")
def task_12(c: Ctx):
    src_db = c.new_db("task12_src")
    c.seed_table(src_db, "items", "id INT PRIMARY KEY, name VARCHAR(32)", [(1, "a")])
    src = c.create_ds("task12-src", role="source")
    dst = c.create_ds("task12-dst", role="target")
    task = c.create_task(
        "task12", source_id=src["id"],
        targets=[{"target_id": dst["id"], "database_mappings": _mapping(src_db, c.db_name("task12_dst"))}],
        mode="full_incremental",
        sync_config={"error_strategy": "stop", "table_exists_strategy": "drop", "sync_structure_only": True},
    )
    c.start_task(task["id"])
    c.wait_status(task["id"], {"failed"}, timeout=60)
    hits = c.wait_log(task["id"], category="error", contains="增量初始化要求完整基线", level="error", timeout=30)
    msg = hits[-1].get("message", "")
    c.check("增量初始化要求完整基线" in msg, "错误日志应保留原始文案", msg)
    c.check("已隐藏" not in msg, "错误日志不应被脱敏", msg)
    c.note("raw_error", msg)
