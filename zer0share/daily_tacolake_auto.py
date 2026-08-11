"""Fail-closed automatic selection for one post-sync tacolake publication."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from zer0share.daily_tacolake_publish import (
    inspect_daily_tacolake_release,
    publish_daily_tacolake_release,
)
from zer0share.tacolake_release import DEFAULT_RELEASE_ID, resolve_release


def next_release_version(
    lake_root: str | Path,
    trade_date: str,
    *,
    release_id: str = DEFAULT_RELEASE_ID,
) -> str:
    lake = Path(lake_root).resolve()
    for revision in range(1, 1000):
        version = f"{trade_date}-v{revision}"
        paths = (
            lake / "data/releases" / release_id / version,
            lake / "manifests/releases" / release_id / version,
            lake / "data/raw/a_share/source=zer0share" / f"snapshot={version}",
            lake / "data/derived/a_share/universe_releases" / f"release={version}",
        )
        if not any(path.exists() for path in paths):
            return version
    raise RuntimeError(f"no free release revision for {trade_date}")


def run_automatic_daily_publish(
    lake_root: str | Path,
    source_root: str | Path,
    trade_date: str,
    *,
    is_trade_day: Callable[[str], bool],
    execute: bool = False,
) -> dict[str, Any]:
    lake = Path(lake_root).resolve()
    if not is_trade_day(trade_date):
        return {
            "status": "skipped_non_trading_day",
            "trade_date": trade_date,
            "would_mutate": False,
        }
    active = resolve_release(lake)
    active_date = active.data_version.rsplit("@", 1)[-1]
    if active_date == trade_date:
        return {
            "status": "already_current",
            "trade_date": trade_date,
            "release_version": active.release_version,
            "data_version": active.data_version,
            "would_mutate": False,
        }
    if active_date > trade_date:
        raise RuntimeError(
            f"active data version is newer than requested date: {active_date} > {trade_date}"
        )
    version = next_release_version(lake, trade_date)
    preview = inspect_daily_tacolake_release(
        lake, source_root, trade_date, release_version=version
    )
    if not execute:
        return preview
    return publish_daily_tacolake_release(
        lake, source_root, trade_date, release_version=version
    )
