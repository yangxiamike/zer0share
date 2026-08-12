"""Phase 1 验收核查：核对重建报告与相邻 tushare stock_st 的一致性。

只读。用法:
    python scripts/verify_stock_st_holes.py [--report <path>]
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = REPO_ROOT / "data"
DEFAULT_REPORT = (
    REPO_ROOT / "docs" / "superpowers" / "reports"
    / "2026-08-10-stock-st-phase1-holes-reconstruction.json"
)


def _st_set(day: str) -> set[str]:
    p = DATA_DIR / "stock" / "stock_st" / f"date={day}" / "data.parquet"
    if not p.exists():
        return set()
    return set(pd.read_parquet(p, columns=["ts_code"])["ts_code"])


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a and not b:
        return 1.0
    return len(a & b) / len(a | b)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    args = parser.parse_args()

    report = json.loads(args.report.read_text(encoding="utf-8"))
    days = report["days"]
    print(f"报告: {args.report}")
    print(f"总体: {report['summary']['days_complete']}/{report['summary']['days_total']} 天完整")
    if report["summary"]["days_partial"]:
        print(f"未完整: {report['summary']['days_partial']}")

    print(f"\n{'日期':<10} {'完整':<4} {'ST数':>5} {'与prev J':>8} {'与next J':>8} {'prev含在ST内':>10}")
    st_dir = DATA_DIR / "stock" / "stock_st"
    nonempty = sorted(
        p.parent.name.removeprefix("date=")
        for p in st_dir.glob("date=*/data.parquet")
        if not pd.read_parquet(p, columns=["ts_code"]).empty
    )
    for day in sorted(days):
        r = days[day]
        st = set(r["st_set"])
        prev = max((d for d in nonempty if d < day), default=None)
        nxt = min((d for d in nonempty if d > day), default=None)
        prev_set = _st_set(prev) if prev else set()
        nxt_set = _st_set(nxt) if nxt else set()
        jp = _jaccard(st, prev_set)
        jn = _jaccard(st, nxt_set)
        containment = len(st & prev_set) / len(prev_set) if prev_set else 1.0
        flag = "OK" if r["full_market_complete"] else "!!"
        print(
            f"{day:<10} {flag:<4} {len(st):>5} {jp:>8.3f} {jn:>8.3f} {containment:>10.3f}"
        )

    # 复现 SHA-256
    recomputed = hashlib.sha256(
        "\n".join(f"{d}:{days[d]['st_set_sha256']}" for d in sorted(days)).encode()
    ).hexdigest()
    print(f"\n整体 SHA-256 复现: {recomputed}")
    print(f"报告记录:           {report['summary']['overall_sha256']}")
    print("一致" if recomputed == report["summary"]["overall_sha256"] else "不一致!!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
