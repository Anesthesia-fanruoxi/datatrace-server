"""Ctx：一次用例运行的上下文。

职责：唯一命名、API 资源创建与清理登记、带超时轮询、日志/指标采集、断言与证据记录。
"""
import json
import re
import time

from client import ApiError


def _short(value, limit=600):
    try:
        s = json.dumps(value, ensure_ascii=False, default=str)
    except Exception:
        s = repr(value)
    return s if len(s) <= limit else s[:limit] + "…"


class Ctx:
    def __init__(self, settings, api, db, run_id, keep=False, verbose=False):
        self.s = settings
        self.api = api
        self.db = db
        self.run_id = run_id
        self.keep = keep
        self.verbose = verbose
        self._cleanups = []  # [(desc, fn)]
        self._dbs = set()
        self._seq = 0
        self.evidence = []
        self.notes = []

    # ------------------------------------------------------------------ 命名
    def unique(self, tag: str) -> str:
        self._seq += 1
        return f"apitest-{self.run_id}-{tag}-{self._seq}"

    def db_name(self, tag: str) -> str:
        self._seq += 1
        name = f"apitest_{self.run_id}_{tag}_{self._seq}".lower()
        name = re.sub(r"[^a-z0-9_]", "_", name)
        return name[:64]

    # ------------------------------------------------------------------ 证据
    def note(self, key: str, value):
        self.evidence.append({"key": key, "value": value})
        if self.verbose:
            print(f"    · {key}: {_short(value, 300)}")

    def info(self, msg: str):
        self.notes.append(msg)
        if self.verbose:
            print(f"    · {msg}")

    # ------------------------------------------------------------------ 清理
    def add_cleanup(self, desc: str, fn):
        self._cleanups.append((desc, fn))

    def run_cleanups(self):
        if self.keep:
            if self._cleanups:
                print(f"  [keep] 跳过 {len(self._cleanups)} 项清理")
            self._cleanups.clear()
            return
        for desc, fn in reversed(self._cleanups):
            try:
                fn()
            except Exception as e:  # 清理失败不阻塞后续清理
                print(f"  [cleanup] {desc} 失败: {e}")
        self._cleanups.clear()

    # ------------------------------------------------------------------ 轮询
    def wait_until(self, fn, desc: str, timeout: float = None, interval: float = None):
        timeout = self.s.timeout if timeout is None else timeout
        interval = self.s.poll_interval if interval is None else interval
        deadline = time.time() + timeout
        last_err = None
        last_val = None
        while True:
            try:
                v = fn()
                last_val = v
                last_err = None
                if v:
                    return v
            except Exception as e:  # 轮询期间的瞬时错误保留到最后
                last_err = e
            if time.time() >= deadline:
                extra = f"；最后异常: {last_err}" if last_err else f"；最后结果: {_short(last_val, 300)}"
                raise AssertionError(f"等待超时（{timeout:.0f}s）：{desc}{extra}")
            time.sleep(interval)

    def wait_gone(self, fn, desc: str, timeout: float = 30.0, interval: float = 0.5):
        """轮询直到 fn() 返回 False（表示资源状态已消失/不再运行）。"""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if not fn():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        raise AssertionError(f"等待超时（{timeout:.0f}s）：{desc}")

    # ------------------------------------------------------------------ 断言
    def check(self, cond, msg: str, evidence=None):
        if not cond:
            suffix = f"；证据: {_short(evidence)}" if evidence is not None else ""
            raise AssertionError(msg + suffix)

    # ------------------------------------------------------------------ 数据库
    def new_db(self, tag: str) -> str:
        name = self.db_name(tag)
        if name in self._dbs:
            return name
        self._dbs.add(name)
        self.db.create_db(name)
        self.add_cleanup(f"drop database {name}", lambda n=name: self.db.drop_db(n))
        return name

    def seed_table(self, db: str, table: str, ddl: str, rows=None, columns=None):
        self.db.create_table(db, table, ddl)
        if rows:
            self.db.insert_rows(db, table, rows, columns)

    # ------------------------------------------------------------------ 凭据/数据源
    def create_credential(self, tag: str, username: str = None, password: str = None, **extra):
        name = self.unique(f"cred-{tag}")
        body = {
            "name": name,
            "username": username if username is not None else self.s.mysql_user,
            "password": password if password is not None else self.s.mysql_password,
            "type": "mysql",
            "permissions": "full",
            "description": "apitest",
        }
        body.update(extra)
        cred = self.api.post("/credentials", body)
        self.add_cleanup(f"delete credential {name}", lambda cid=cred["id"]: self._delete_credential(cid))
        return cred

    def _delete_credential(self, cred_id):
        try:
            self.api.delete(f"/credentials/{cred_id}")
        except ApiError:
            pass

    def create_ds(self, tag: str, *, credential_id=None, username=None, password=None,
                  host=None, port=None, role="both", database_name="", name=None):
        ds_name = name or self.unique(f"ds-{tag}")
        body = {
            "name": ds_name,
            "type": "mysql",
            "role": role,
            "host": host or self.s.mysql_host,
            "port": int(port or self.s.mysql_port),
            "database_name": database_name,
        }
        if credential_id:
            body["credential_id"] = credential_id
        else:
            body["username"] = username if username is not None else self.s.mysql_user
            body["password"] = password if password is not None else self.s.mysql_password
        ds = self.api.post("/datasources", body)
        self.add_cleanup(f"delete datasource {ds_name}", lambda did=ds["id"]: self._delete_ds(did))
        return ds

    def _delete_ds(self, ds_id):
        try:
            self.api.delete(f"/datasources/{ds_id}")
        except ApiError:
            pass

    # ------------------------------------------------------------------ 任务
    def create_task(self, tag: str, *, source_id: str, targets: list, mode: str = "full",
                    sync_config: dict = None, runtime: dict = None, name: str = None, remark: str = ""):
        """targets: [{"target_id": id, "database_mappings": [{"source_db","target_db","tables":[{"source_table","target_table","selected"}]}]}]"""
        task_name = name or self.unique(f"task-{tag}")
        cfg = {
            "targets": targets,
            "sync_config": {"error_strategy": "stop", "table_exists_strategy": "drop", **(sync_config or {})},
        }
        if runtime:
            cfg["runtime"] = runtime
        target_ids = [t["target_id"] for t in targets]
        body = {
            "name": task_name,
            "mode": mode,
            "source_id": source_id,
            "target_id": target_ids[0],
            "target_ids": target_ids,
            "config": cfg,
            "remark": remark,
        }
        task = self.api.post("/tasks", body)
        self.add_cleanup(f"delete task {task_name}", lambda tid=task["id"]: self._delete_task(tid))
        return task

    def _delete_task(self, task_id):
        try:
            self.api.post(f"/tasks/{task_id}/stop", allow_error=True)
        except Exception:
            pass
        try:
            self.wait_gone(lambda: self.api.get(f"/tasks/{task_id}").get("is_running"), "任务停止", timeout=20)
        except Exception:
            pass
        try:
            self.api.delete(f"/tasks/{task_id}")
        except ApiError as e:
            print(f"  [cleanup] 删除任务 {task_id} 失败: {e}")

    def start_task(self, task_id: str, allow_error: bool = False):
        return self.api.post(f"/tasks/{task_id}/start", allow_error=allow_error)

    def stop_task(self, task_id: str, allow_error: bool = False):
        return self.api.post(f"/tasks/{task_id}/stop", allow_error=allow_error)

    def task(self, task_id: str):
        return self.api.get(f"/tasks/{task_id}")

    def wait_status(self, task_id: str, statuses, timeout: float = None, desc: str = None):
        statuses = set(statuses)

        def probe():
            t = self.task(task_id)
            if t.get("status") in statuses:
                return t
            return None

        try:
            t = self.wait_until(probe, desc or f"任务状态进入 {sorted(statuses)}", timeout=timeout)
        except AssertionError:
            t = self.task(task_id)
            raise AssertionError(
                f"任务状态未进入 {sorted(statuses)}，当前 status={t.get('status')} step={t.get('current_step')} "
                f"is_running={t.get('is_running')}；最近日志={_short(self._recent_messages(task_id, 8), 800)}"
            )
        self.note("task_status", {k: t.get(k) for k in ("status", "current_step", "full_sync_completed")})
        return t

    def wait_step(self, task_id: str, step: str, want: str = "completed", timeout: float = None):
        def probe():
            st = self.api.get(f"/tasks/{task_id}/step-status") or {}
            return st if st.get(step) == want else None

        try:
            st = self.wait_until(probe, f"步骤 {step} 变为 {want}", timeout=timeout)
        except AssertionError:
            st = self.api.get(f"/tasks/{task_id}/step-status") or {}
            raise AssertionError(f"步骤 {step} 未变为 {want}；当前步骤状态={_short(st)}")
        self.note("step_status", st)
        return st

    def wait_tables(self, task_id: str, keys, want: str = "completed", timeout: float = None):
        keys = list(keys)

        def probe():
            st = self.api.get(f"/tasks/{task_id}/table-status") or {}
            return st if all(st.get(k) == want for k in keys) else None

        try:
            st = self.wait_until(probe, f"表状态 {keys} 变为 {want}", timeout=timeout)
        except AssertionError:
            st = self.api.get(f"/tasks/{task_id}/table-status") or {}
            raise AssertionError(f"表状态未全部变为 {want}；当前={_short(st)}")
        self.note("table_status", {k: st.get(k) for k in keys})
        return st

    # ------------------------------------------------------------------ 日志
    def task_logs(self, task_id: str):
        return self.api.get(f"/tasks/{task_id}/logs") or []

    def system_logs(self, **filters):
        params = {k: v for k, v in filters.items() if v is not None}
        return self.api.get("/system/logs", params=params) or []

    def _recent_messages(self, task_id: str, n: int = 10):
        try:
            rows = self.task_logs(task_id)
        except Exception:
            return []
        return [f"{r.get('level')}/{r.get('category')}: {r.get('message')}" for r in rows[-n:]]

    @staticmethod
    def _match_log(row, category=None, contains=None, level=None):
        if category is not None and row.get("category") != category:
            return False
        if level is not None and row.get("level") != level:
            return False
        if contains is not None and contains not in (row.get("message") or ""):
            return False
        return True

    def wait_log(self, task_id: str, *, category=None, contains=None, level=None,
                 count: int = 1, timeout: float = None, desc: str = None):
        def probe():
            rows = self.task_logs(task_id)
            hits = [r for r in rows if self._match_log(r, category, contains, level)]
            return hits if len(hits) >= count else None

        desc = desc or f"日志出现 category={category} contains={contains!r} level={level} ×{count}"
        try:
            hits = self.wait_until(probe, desc, timeout=timeout)
        except AssertionError:
            recent = self._recent_messages(task_id, 15)
            raise AssertionError(f"等待日志超时：{desc}；最近日志={_short(recent, 1200)}")
        self.note("log_match", hits[-1])
        return hits

    def find_logs(self, task_id: str, *, category=None, contains=None, level=None):
        return [r for r in self.task_logs(task_id) if self._match_log(r, category, contains, level)]

    # ------------------------------------------------------------------ 可观测指标
    def kafka(self):
        return self.api.get("/system/kafka") or {}

    def kafka_flow(self, task_id: str):
        flows = self.kafka().get("flows") or []
        matched = [f for f in flows if f.get("task_id") == task_id]
        if not matched:
            return None
        return max(matched, key=lambda f: f.get("produced", 0))

    def pipeline_group(self, task_id: str):
        data = self.api.get("/system/pipeline") or {}
        for g in data.get("groups") or []:
            if g.get("task") == task_id:
                return g
        return None

    def write_stats(self):
        return self.api.get("/metrics/write-stats") or {}

    def middleware(self):
        return self.api.get("/system/middleware") or {}

    # ------------------------------------------------------------------ 数据比对
    def rows(self, db: str, table: str, order_by: str = "id"):
        return self.db.rows(db, table, order_by)

    def assert_rows_equal(self, src_db: str, dst_db: str, table: str, order_by: str = "id", columns=None):
        src = self.rows(src_db, table, order_by)
        dst = self.rows(dst_db, table, order_by)
        if columns:
            src = [{k: r.get(k) for k in columns} for r in src]
            dst = [{k: r.get(k) for k in columns} for r in dst]
        self.note("row_counts", {"source": len(src), "target": len(dst), "table": f"{src_db}.{table}->{dst_db}.{table}"})
        if src != dst:
            raise AssertionError(
                f"源/目标数据不一致：source={len(src)} 行，target={len(dst)} 行；"
                f"source_sample={_short(src[:3], 300)}；target_sample={_short(dst[:3], 300)}"
            )
        return src
