#!/usr/bin/env python3
"""把现有 contracts/e2e 测试逐条初筛成抽取分类。

方法：**先按文件的真实依赖定性**（这个能从 import 判定，比较硬），再用测试名
把明显属于实现内部的挑出来。名字关键词单独用会得到 185 条 unclassified，
不可用；所以它只做覆盖修正，不做主判据。

- spec-data   ：只断言 contracts 模块的常量/夹具，不碰 HTTP。→ 可编译进 spec/*.json
- http        ：用 TestClient/httpx 打 HTTP 接口。→ case 候选
- internal    ：断言调度、重连、指纹、装配等实现细节。→ 保留为结构化单测

输出：conformance/extraction-map.json（逐条）+ 终端摘要。
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent / "extraction-map.json"

# 文件级默认，依据是该文件的实际 import/用法（人工确认过一遍）。
FILE_DEFAULT = {
    "test_contracts.py": "spec-data",
    "test_protocol_v1_design.py": "spec-data",
    "test_public_compat_table.py": "spec-data",
    "test_word_timestamps_semantics.py": "spec-data",
    "test_nyralei_contract.py": "spec-data",
    "test_j5_public_columns.py": "http",
    "test_m1_public_api.py": "http",
    "test_openai_compat.py": "http",
    "test_m1_restart_reconcile.py": "internal",
    "test_wp5_dispatcher_wiring.py": "internal",
}

# 覆盖规则：只把明确属于实现内部的挑出来（HTTP 层看不到、也不该承诺）。
INTERNAL_OVERRIDE = re.compile(
    r"fingerprint|dispatch_attempt|dispatcher|wiring|reconcil|restart|lease|"
    r"nats|sqlite|queue_depth|internal|_builder|_loader|_factory",
    re.IGNORECASE,
)


def main() -> int:
    rows = []
    summary: dict[str, dict[str, int]] = {}
    for group in ("contracts", "e2e"):
        for path in sorted((ROOT / "tests" / group).glob("test_*.py")):
            text = path.read_text("utf-8-sig")
            names = re.findall(r"^def (test_\w+)", text, re.MULTILINE)
            names += re.findall(r"^    def (test_\w+)", text, re.MULTILINE)
            default = FILE_DEFAULT.get(path.name, "unclassified")
            per_file = summary.setdefault(path.name, {})
            for name in names:
                b = "internal" if INTERNAL_OVERRIDE.search(name) else default
                per_file[b] = per_file.get(b, 0) + 1
                rows.append({"group": group, "file": path.name, "test": name, "bucket": b})

    OUT.write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")

    agg: dict[str, int] = {}
    for per_file in summary.values():
        for b, n in per_file.items():
            agg[b] = agg.get(b, 0) + n
    total = sum(agg.values())
    print(f"共 {total} 条测试\n")
    for b, n in sorted(agg.items(), key=lambda kv: -kv[1]):
        print(f"  {b:<12} {n:>4}  ({n * 100 // total}%)")
    print("\n按文件：")
    for fname, per_file in summary.items():
        detail = " ".join(f"{b}={n}" for b, n in sorted(per_file.items(), key=lambda kv: -kv[1]))
        print(f"  {fname:<32} {sum(per_file.values()):>4}   {detail}")
    print(f"\n逐条清单: {OUT.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
