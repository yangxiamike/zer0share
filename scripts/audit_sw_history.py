"""Read-only refresh audit for Tushare Shenwan membership history."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from zer0share.config import load_config  # noqa: E402
from zer0share.fetcher import TushareFetcher  # noqa: E402
from zer0share.schema import SW_MEMBER_COLS  # noqa: E402


def _digest(frame: pd.DataFrame) -> str:
    normalized = frame.loc[:, SW_MEMBER_COLS].fillna("<NULL>").astype(str).sort_values(
        ["ts_code", "l3_code", "in_date", "out_date"], kind="stable"
    )
    return hashlib.sha256(pd.util.hash_pandas_object(normalized, index=False).values.tobytes()).hexdigest()


def run_networked_staging_audit(
    *,
    fetch_sw_members: Callable[[], pd.DataFrame],
    stage_path: Path,
    local_path: Path,
    output_path: Path,
) -> dict[str, object]:
    """Fetch and stage a comparison snapshot; callers inject all I/O boundaries."""
    fetched = fetch_sw_members()
    fetched = fetched.loc[:, SW_MEMBER_COLS]
    duplicate_keys = int(fetched.duplicated(["ts_code", "l3_code", "in_date"]).sum())
    null_required = int(fetched[["ts_code", "l1_code", "in_date"]].isna().any(axis=1).sum())
    in_dates = pd.to_datetime(fetched["in_date"], errors="coerce")
    out_dates = pd.to_datetime(fetched["out_date"], errors="coerce")
    invalid_intervals = int((out_dates.notna() & (out_dates < in_dates)).sum())
    if duplicate_keys or null_required or invalid_intervals:
        raise RuntimeError(
            f"invalid source membership duplicate={duplicate_keys} null={null_required} intervals={invalid_intervals}"
        )

    stage_path.parent.mkdir(parents=True, exist_ok=True)
    temp = stage_path.with_suffix(".parquet.tmp")
    pq.write_table(pa.Table.from_pandas(fetched, preserve_index=False), temp)
    reread = pq.ParquetFile(temp).read().to_pandas()
    if len(reread) != len(fetched) or _digest(reread) != _digest(fetched):
        raise RuntimeError("staged Shenwan membership reread mismatch")
    os.replace(temp, stage_path)

    local = pq.ParquetFile(local_path).read().to_pandas()
    key = ["ts_code", "l3_code", "in_date"]
    source_keys = set(map(tuple, fetched[key].fillna("<NULL>").astype(str).to_numpy()))
    local_keys = set(map(tuple, local[key].fillna("<NULL>").astype(str).to_numpy()))

    samples = {}
    for code, dates in {
        "000007.SZ": ["20090527", "20090528", "20130630", "20130701"],
        "600071.SH": ["20090105", "20100104", "20130131"],
        "601678.SH": ["20100104", "20130131", "20160809"],
    }.items():
        rows = fetched.loc[fetched["ts_code"].eq(code)]
        samples[code] = {}
        for date in dates:
            active = rows.loc[
                rows["in_date"].astype(str).le(date)
                & (rows["out_date"].isna() | rows["out_date"].astype(str).ge(date))
            ]
            samples[code][date] = {
                "covered": not active.empty,
                "l1_codes": sorted(active["l1_code"].dropna().astype(str).unique().tolist()),
            }

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "configured Tushare Pro index_member_all, SW2014/SW2021, is_new Y and N",
        "source_rows": len(fetched),
        "local_rows": len(local),
        "source_digest": _digest(fetched),
        "local_digest": _digest(local),
        "identical": _digest(fetched) == _digest(local),
        "source_only_keys": len(source_keys - local_keys),
        "local_only_keys": len(local_keys - source_keys),
        "validation": {
            "duplicate_keys": duplicate_keys,
            "null_required_keys": null_required,
            "invalid_intervals": invalid_intervals,
        },
        "publication": "reuse" if _digest(fetched) == _digest(local) else "conflict_no_overwrite",
        "staging": str(stage_path),
        "gap_samples": samples,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> None:
    logger.disable("zer0share.fetcher")
    cfg = load_config(ROOT / "config" / "settings.toml")
    report_root = ROOT / "docs" / "superpowers" / "reports" / "tushare_daily_20090105_20161230"
    report = run_networked_staging_audit(
        fetch_sw_members=TushareFetcher(cfg.tushare_token).fetch_sw_member,
        stage_path=cfg.data_dir
        / ".backfill_staging"
        / "tushare_daily_20090105_20161230"
        / "sw_member"
        / "data.parquet",
        local_path=cfg.data_dir / "stock" / "industry" / "sw_member" / "data.parquet",
        output_path=report_root / "sw_history_audit.json",
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
