#!/usr/bin/env python3
"""DataTrace 接口自动化测试入口（接口驱动 + vlogs/VM/指标观测断言）。

用法：
  python tests/apitest/run.py --list
  python tests/apitest/run.py --suite smoke
  python tests/apitest/run.py --case CRED-01,FULL-01
  python tests/apitest/run.py --suite all --clean
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import load_settings  # noqa: E402
import runner  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser(description="DataTrace 接口自动化测试")
    parser.add_argument("--list", action="store_true", help="列出所有用例")
    parser.add_argument("--case", default="", help="指定用例 ID，逗号分隔")
    parser.add_argument("--suite", default="all", help="smoke/p0 或 all（默认 all）")
    parser.add_argument("--clean", action="store_true", help="先清理 apitest- 前缀遗留资源")
    parser.add_argument("--keep", action="store_true", help="失败/成功后都不清理资源（调试用）")
    parser.add_argument("-v", "--verbose", action="store_true", help="输出证据与完整错误")
    parser.add_argument("--api-base", default="", help="覆盖 DT_API_BASE")
    args = parser.parse_args(argv)

    settings = load_settings()
    if args.api_base:
        settings.api_base = args.api_base.rstrip("/")

    runner.load_cases()
    if args.list:
        for c in runner.select_cases(suite=args.suite):
            print(f"{c.id:<10} {c.priority:<3} {c.title}")
        print(f"共 {len(runner.select_cases(suite=args.suite))} 条")
        return 0

    if args.clean:
        runner.clean_stale(settings)

    ids = [x.strip() for x in args.case.split(",") if x.strip()] if args.case else None
    cases = runner.select_cases(ids=ids, suite=args.suite)
    if not cases:
        print("没有匹配的用例")
        return 1

    results = runner.run_cases(cases, settings, keep=args.keep, verbose=args.verbose)
    failed = [r for r in results if r["status"] == "FAIL"]
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
