from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

from zer0share.daily_tacolake_auto import run_automatic_daily_publish


REPO_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake-root", required=True, type=Path)
    parser.add_argument("--source-root", type=Path, default=REPO_ROOT / "data")
    parser.add_argument("--trade-date")
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    trade_date = args.trade_date or datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")

    def is_trade_day(value: str) -> bool:
        calendar_path = args.source_root / "stock/trade_cal/exchange=SSE/data.parquet"
        if not calendar_path.is_file():
            raise FileNotFoundError(f"local SSE trade calendar not found: {calendar_path}")
        calendar = pq.read_table(calendar_path, columns=["cal_date", "is_open"]).to_pandas()
        row = calendar[calendar["cal_date"].astype(str) == value]
        return bool(len(row) == 1 and int(row.iloc[0]["is_open"]) == 1)

    result = run_automatic_daily_publish(
        args.lake_root,
        args.source_root,
        trade_date,
        is_trade_day=is_trade_day,
        execute=args.execute,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
