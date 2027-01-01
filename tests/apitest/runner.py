"""用例注册、执行与报告。"""
import importlib
import json
import os
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from client import Api, ApiError
from config import Settings
from ctx import Ctx
from db import DB

CASE_MODULES = ("cases_cred", "cases_ds", "cases_task", "cases_sync", "cases_log")
PREFIX = "apitest-"


@dataclass
class Case:
    id: str
    priority: str
    title: str
    fn: object
    tags: tuple = field(default_factory=tuple)


CASES = []


def case(cid: str, priority: str, title: str, tags=()):
    """注册用例：ID 与 docs/测试用例.md 保持一致。"""

    def deco(fn):
        CASES.append(Case(cid, priority, title, fn, tuple(tags)))
        return fn

    return deco


class SkipCase(Exception):
    """环境不满足时的显式跳过。"""


def load_cases():
    if not CASES:
        for mod in CASE_MODULES:
            importlib.import_module(mod)
    return CASES


def select_cases(ids=None, suite="all", priorities=None):
    cases = load_cases()
    if ids:
        wanted = [x.strip() for x in ids if x.strip()]
        by_id = {c.id: c for c in cases}
        missing = [x for x in wanted if x not in by_id]
        if missing:
            raise SystemExit(f"未知用例: {', '.join(missing)}")
        return [by_id[x] for x in wanted]
    if priorities:
        return [c for c in cases if c.priority in priorities]
    suite = (suite or "all").lower()
    if suite in ("smoke", "p0"):
        return [c for c in cases if c.priority == "P0"]
    if suite == "all":
        return list(cases)
    raise SystemExit(f"未知 suite: {suite}")


def run_case(c: Case, settings: Settings, run_id: str, keep=False, verbose=False):
    api = Api(settings.api_base)
    db = DB(settings)
    ctx = Ctx(settings, api, db, run_id, keep=keep, verbose=verbose)
    started = time.time()
    status = "PASS"
    error = None
    try:
        c.fn(ctx)
    except SkipCase as e:
        status = "SKIP"
        error = str(e)
    except AssertionError as e:
        status = "FAIL"
        error = str(e)
    except Exception as e:  # 非断言错误也按失败记录并保留堆栈
        status = "FAIL"
        error = f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=8)}"
    finally:
        try:
            ctx.run_cleanups()
        except Exception as e:
            print(f"  [cleanup] 异常: {e}")
        db.close()
    return {
        "id": c.id,
        "title": c.title,
        "priority": c.priority,
        "status": status,
        "duration": round(time.time() - started, 2),
        "error": error,
        "evidence": ctx.evidence,
        "notes": ctx.notes,
    }


def _report_dir() -> Path:
    base = os.environ.get("DT_REPORT_DIR")
    path = Path(base) if base else Path(__file__).resolve().parent / "reports"
    path.mkdir(parents=True, exist_ok=True)
    return path


def run_cases(cases, settings: Settings, keep=False, verbose=False, report=True):
    run_id = datetime.now().strftime("%H%M%S") + os.urandom(2).hex()
    print(f"=== DataTrace API 自动化测试  run_id={run_id} ===")
    print(f"API: {settings.api_base}   MySQL: {settings.mysql_desc}")
    if keep:
        print("注意：--keep 已开启，用例资源不会被清理")
    results = []
    t0 = time.time()
    for c in cases:
        print(f"[RUN ] {c.id} {c.title} ...", flush=True)
        r = run_case(c, settings, run_id, keep=keep, verbose=verbose)
        results.append(r)
        if r["status"] == "PASS":
            print(f"[PASS] {c.id} ({r['duration']}s)", flush=True)
        elif r["status"] == "SKIP":
            print(f"[SKIP] {c.id} ({r['duration']}s) {r['error']}", flush=True)
        else:
            line = (r["error"] or "").splitlines()[0] if r["error"] else ""
            print(f"[FAIL] {c.id} ({r['duration']}s) {line}", flush=True)
            if verbose and r["error"]:
                for ln in r["error"].splitlines()[1:12]:
                    print(f"       {ln}", flush=True)
    total = time.time() - t0
    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")
    skipped = sum(1 for r in results if r["status"] == "SKIP")
    print(f"\n汇总：{passed} 通过 / {failed} 失败 / {skipped} 跳过，共 {len(results)} 条，用时 {total:.1f}s")
    if report:
        out = _report_dir() / f"report-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{run_id}.json"
        payload = {
            "run_id": run_id,
            "api_base": settings.api_base,
            "mysql": settings.mysql_desc,
            "started_at": datetime.now().isoformat(timespec="seconds"),
            "duration": round(total, 2),
            "summary": {"pass": passed, "fail": failed, "skip": skipped, "total": len(results)},
            "cases": results,
        }
        out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"报告：{out}")
    return results


def clean_stale(settings: Settings):
    """清理本套件（apitest- 前缀）遗留的任务、数据源、凭据。"""
    api = Api(settings.api_base)
    removed = {"tasks": 0, "datasources": 0, "credentials": 0}

    def is_ours(item):
        return str(item.get("name", "")).startswith(PREFIX)

    try:
        tasks = api.get("/tasks") or []
    except ApiError as e:
        print(f"无法列出任务: {e}")
        tasks = []
    for t in tasks:
        if not is_ours(t):
            continue
        tid = t["id"]
        try:
            if t.get("is_running"):
                api.post(f"/tasks/{tid}/stop", allow_error=True)
                deadline = time.time() + 15
                while time.time() < deadline:
                    cur = api.get(f"/tasks/{tid}")
                    if not cur.get("is_running"):
                        break
                    time.sleep(0.5)
            api.delete(f"/tasks/{tid}")
            removed["tasks"] += 1
        except ApiError as e:
            print(f"  清理任务 {t.get('name')} 失败: {e}")

    for d in api.get("/datasources") or []:
        if not is_ours(d):
            continue
        try:
            api.delete(f"/datasources/{d['id']}")
            removed["datasources"] += 1
        except ApiError as e:
            print(f"  清理数据源 {d.get('name')} 失败: {e}")

    for cred in api.get("/credentials") or []:
        if not is_ours(cred):
            continue
        try:
            api.delete(f"/credentials/{cred['id']}")
            removed["credentials"] += 1
        except ApiError as e:
            print(f"  清理凭据 {cred.get('name')} 失败: {e}")

    print(f"已清理遗留资源：{removed}")
    return removed
