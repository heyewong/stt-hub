#!/usr/bin/env python3
"""Coverage report for the conformance suite: what the runner can judge, and
what the cases actually judge.

Three questions, all answered from files (no server, no network):

1. **Operators** - the runner implements a set of assertion operators; the cases
   use a set of them. ``implemented - used`` is dead judging code (or an
   untested contract area), ``used - implemented`` is a case that cannot run.
2. **Expect keys** - same idea one level up (``status``, ``json``, ...).
3. **Routes** - the server's route table versus the paths the cases request. A
   route with no case is a contract surface with no evidence.

The point is not a number going up. It is that "we did not test this" becomes a
list someone can read, instead of an absence nobody notices.

Usage::

    python conformance/coverage.py
    python conformance/coverage.py --json-out coverage.json
    python conformance/coverage.py --fail-on-unused-operators   # for CI
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent

#: Operators that are implemented but deliberately unused. Each needs a reason,
#: otherwise the report turns into a list nobody reads and stops being a signal.
UNUSED_OPERATOR_ALLOWLIST: dict[str, str] = {
    "lte": (
        "没有稳定的数值上界可断：progress 是 nullable（未知就说未知，不伪造 0/1），"
        "dispatch_attempts 的上界随 max_deliver 配置变化，时间戳只能断言「非空/是数」。"
        "等契约里出现真正的上界字段再用；先登记，别让它悄悄消失。"
    ),
}


def implemented_operators() -> set[str]:
    source = (HERE / "runner.py").read_text(encoding="utf-8")
    return set(re.findall(r'op == "([a-z_0-9]+)"', source))


def implemented_expect_keys() -> set[str]:
    source = (HERE / "runner.py").read_text(encoding="utf-8")
    block = re.search(r"EXPECT_KEYS = frozenset\((.*?)\)", source, re.S)
    if not block:
        return set()
    return set(re.findall(r'"([a-z_0-9]+)"', block.group(1)))


def load_cases() -> list[dict]:
    cases: list[dict] = []
    for path in sorted((HERE / "cases").glob("*.json")):
        doc = json.loads(path.read_text(encoding="utf-8"))
        for case in doc if isinstance(doc, list) else doc.get("cases", []):
            case["_file"] = path.name
            cases.append(case)
    return cases


def walk_operators(node, operators: set[str], used: Counter, unknown: list[str], path: str = "$") -> None:
    """Count operator keys anywhere inside an expectation tree.

    The one ambiguity that matters: in ``check_json`` a dict maps *paths* to
    assertion blocks, while a block maps *operators* to arguments. So a dict is a
    block only if it contains at least one known operator; otherwise its keys are
    paths and we recurse. Mistaking the two would report every field name as an
    unknown operator (which the first version of this script did).
    """
    if isinstance(node, dict):
        if any(key in operators for key in node):
            for key, value in node.items():
                if key in operators:
                    used[key] += 1
                    walk_operators(value, operators, used, unknown, f"{path}.{key}")
                else:
                    unknown.append(f"{path}.{key}")
        else:
            for key, value in node.items():
                walk_operators(value, operators, used, unknown, f"{path}.{key}")
    elif isinstance(node, list):
        for i, item in enumerate(node):
            walk_operators(item, operators, used, unknown, f"{path}[{i}]")


def server_routes() -> list[str]:
    """Route templates from the Python server's decorators, e.g. GET /healthz."""
    app = ROOT / "src" / "stt_hub" / "server" / "app.py"
    if not app.exists():
        return []
    routes = []
    for method, path in re.findall(
        r'@app\.(get|post|put|delete|patch)\("([^"]+)"', app.read_text(encoding="utf-8")
    ):
        routes.append(f"{method.upper()} {path}")
    return routes


def normalize(path: str) -> str:
    """Template values collapse to ``{}`` so a case path can be compared to a route."""
    path = path.split("?")[0]
    path = re.sub(r"\{\{[^}]+\}\}", "{}", path)
    path = re.sub(r"\{[^}]+\}", "{}", path)
    return path.rstrip("/") or "/"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json-out")
    parser.add_argument(
        "--fail-on-unused-operators",
        action="store_true",
        help="未使用算子必须登记在 UNUSED_OPERATOR_ALLOWLIST 并写原因",
    )
    args = parser.parse_args(argv)

    operators = implemented_operators()
    expect_keys = implemented_expect_keys()
    cases = load_cases()

    used_ops: Counter = Counter()
    used_expect: Counter = Counter()
    unknown_ops: list[str] = []
    for case in cases:
        for name in ("expect", "expect_after"):
            block = case.get(name)
            if not isinstance(block, dict):
                continue
            for key in block:
                used_expect[key] += 1
            # 顶层是 expect 键，不是断言块：逐个键下钻，别把 status/json 当算子。
            where = f"{case['id']}.{name}"
            for key in ("json", "text", "headers"):
                if key in block:
                    walk_operators(block[key], operators, used_ops, unknown_ops, f"{where}.{key}")
            if "has_keys" in block:
                used_ops["has_keys"] += 1

    routes = server_routes()
    covered_routes = Counter()
    for case in cases:
        request = case.get("request")
        if isinstance(request, dict) and "path" in request:
            covered_routes[f"{request.get('method', 'GET').upper()} {normalize(request['path'])}"] += 1
        poll = case.get("poll")
        if isinstance(poll, dict) and "path" in poll:
            covered_routes[f"GET {normalize(poll['path'])}"] += 1

    unused_ops = sorted(operators - set(used_ops))
    unacknowledged = [op for op in unused_ops if op not in UNUSED_OPERATOR_ALLOWLIST]
    unused_expect = sorted(expect_keys - set(used_expect))
    uncovered = sorted(
        route for route in routes if f"{route.split(' ')[0]} {normalize(route.split(' ', 1)[1])}" not in covered_routes
    )

    print(f"用例: {len(cases)} 条，来自 {len(set(c['_file'] for c in cases))} 个文件")
    print(f"\n算子：实现 {len(operators)} 个，用到 {len(used_ops)} 个")
    if unused_ops:
        print("  未使用：")
        for op in unused_ops:
            reason = UNUSED_OPERATOR_ALLOWLIST.get(op, "<未登记>")
            print(f"    {op}: {reason}")
    else:
        print("  未使用：无")
    if unknown_ops:
        print(f"  未知算子 {len(unknown_ops)} 处（用例跑不起来）：{unknown_ops[:5]}")

    print(f"\nexpect 键：实现 {len(expect_keys)} 个，用到 {len(used_expect)} 个")
    if unused_expect:
        print(f"  未使用：{unused_expect}")

    print(f"\n路由：服务端 {len(routes)} 条，用例覆盖 {len(routes) - len(uncovered)} 条")
    for route in uncovered:
        print(f"  无用例：{route}")

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(
                {
                    "cases": len(cases),
                    "operators": {
                        "implemented": sorted(operators),
                        "used": dict(used_ops),
                        "unused": unused_ops,
                        "unknown": unknown_ops,
                    },
                    "expect_keys": {
                        "implemented": sorted(expect_keys),
                        "used": dict(used_expect),
                        "unused": unused_expect,
                    },
                    "routes": {"server": routes, "uncovered": uncovered},
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

    if unknown_ops:
        print("\n失败：有用例引用了未实现的算子", file=sys.stderr)
        return 1
    if args.fail_on_unused_operators and unacknowledged:
        print(
            f"\n失败：未使用算子未登记说明：{unacknowledged}", file=sys.stderr
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
