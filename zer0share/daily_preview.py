"""Read-only local adapters for previewing the guarded daily release chain."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from zer0share.api import LocalPro
from zer0share.daily_release import DailyAdapters, DailyReleaseOrchestrator


REQUIRED_DAILY_PARTITIONS = {
    "stock_daily_kline": ("stock", "daily_kline"),
    "stock_adj_factor": ("stock", "adj_factor"),
    "stock_daily_basic": ("stock", "daily_basic"),
    "stock_stock_st": ("stock", "stock_st"),
    "stock_suspend_d": ("stock", "suspend_d"),
    "stock_stk_limit": ("stock", "stk_limit"),
}


class PublishedReleaseInspector:
    def __init__(self, pro: LocalPro):
        if pro.release_version is None or pro.data_version is None:
            raise ValueError("daily preview requires a published tacolake release")
        self.pro = pro

    def is_trade_day(self, trade_date: str) -> bool:
        calendar = self.pro.trade_cal(
            exchange="SSE",
            start_date=trade_date,
            end_date=trade_date,
            fields="cal_date,is_open",
        )
        return bool(
            len(calendar) == 1
            and str(calendar.iloc[0]["cal_date"]) == trade_date
            and int(calendar.iloc[0]["is_open"]) == 1
        )

    def discover_gaps(self, trade_date: str) -> list[dict[str, Any]]:
        gaps = []
        for dataset_id, path_parts in REQUIRED_DAILY_PARTITIONS.items():
            partition = self.pro.data_dir.joinpath(
                *path_parts, f"date={trade_date}", "data.parquet"
            )
            if not partition.is_file():
                gaps.append(
                    {
                        "dataset_id": dataset_id,
                        "trade_date": trade_date,
                        "reason": "published_partition_missing",
                    }
                )
        return gaps


def preview_daily_release(
    lake_root: str | Path,
    trade_date: str,
    *,
    release_version: str | None = None,
) -> dict[str, Any]:
    pro = LocalPro.from_tacolake(lake_root, release_version=release_version)
    inspector = PublishedReleaseInspector(pro)
    adapters = DailyAdapters(
        is_trade_day=inspector.is_trade_day,
        discover_gaps=inspector.discover_gaps,
    )
    result = DailyReleaseOrchestrator(Path(lake_root) / "data/daily_state", adapters).run(
        trade_date
    )
    return {
        **result,
        "release_version": pro.release_version,
        "data_version": pro.data_version,
        "published_raw_root": str(pro.data_dir),
    }
