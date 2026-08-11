"""Deterministic old/new API reconciliation for one published tacolake release."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pandas as pd

from zer0share.api import LocalPro


DUAL_RUN_CASES: tuple[tuple[str, dict[str, Any]], ...] = (
    ("stock_basic", {}),
    ("trade_cal", {"start_date": "20260801", "end_date": "20260810"}),
    ("daily", {"trade_date": "20090105"}),
    ("daily", {"trade_date": "20171020"}),
    ("daily", {"trade_date": "20260810"}),
    ("daily", {"ts_code": "601995.SH", "start_date": "20240122", "end_date": "20240130"}),
    ("adj_factor", {"trade_date": "20090105"}),
    ("adj_factor", {"trade_date": "20171020"}),
    ("adj_factor", {"trade_date": "20260810"}),
    ("daily_basic", {"trade_date": "20090105"}),
    ("daily_basic", {"trade_date": "20171020"}),
    ("daily_basic", {"trade_date": "20260810"}),
    ("stock_st", {"trade_date": "20160809"}),
    ("stock_st", {"trade_date": "20260810"}),
    ("stock_status_vendor", {"trade_date": "20090105"}),
    ("stock_status_vendor", {"trade_date": "20260807"}),
    ("stock_status_daily", {"trade_date": "20090105"}),
    ("stock_status_daily", {"trade_date": "20260807"}),
    ("stock_status_daily", {"trade_date": "20260810"}),
    ("suspend_d", {"trade_date": "20200407"}),
    ("suspend_d", {"trade_date": "20260810"}),
    ("stk_limit", {"trade_date": "20200407"}),
    ("stk_limit", {"trade_date": "20260810"}),
    ("index_classify", {}),
    ("index_member_all", {}),
    ("index_weight", {"index_code": "399300.SZ", "trade_date": "20260701"}),
    ("universe", {"universe": "univ_research_base", "trade_date": "20260810"}),
    ("universe", {"universe": "univ_trade_base", "trade_date": "20260810"}),
    ("universe", {"universe": "univ_trade_mainboard", "trade_date": "20260810"}),
    ("universe", {"universe": "univ_trade_hs300", "trade_date": "20260810"}),
    ("universe", {"universe": "univ_trade_zz500", "trade_date": "20260810"}),
    ("universe", {"universe": "univ_trade_zz1000", "trade_date": "20260810"}),
)


def _normalise_value(value: Any) -> Any:
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        value = value.item()
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def dataframe_fingerprint(frame: pd.DataFrame) -> dict[str, Any]:
    columns = sorted(str(column) for column in frame.columns)
    records = []
    for row in frame.loc[:, columns].to_dict("records"):
        normalised = {key: _normalise_value(value) for key, value in row.items()}
        records.append(
            json.dumps(normalised, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        )
    payload = json.dumps(
        {"columns": columns, "records": sorted(records)},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return {
        "rows": len(frame),
        "columns": columns,
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def reconcile_tacolake_release(
    legacy_data_root: str | Path,
    lake_root: str | Path,
    *,
    release_version: str,
) -> dict[str, Any]:
    legacy = LocalPro(Path(legacy_data_root).resolve())
    published = LocalPro.from_tacolake(lake_root, release_version=release_version)
    checks = []
    for number, (api_name, params) in enumerate(DUAL_RUN_CASES, start=1):
        old = dataframe_fingerprint(getattr(legacy, api_name)(**params))
        new = dataframe_fingerprint(getattr(published, api_name)(**params))
        checks.append(
            {
                "check_id": f"dual-{number:02d}",
                "api": api_name,
                "params": params,
                "old": old,
                "new": new,
                "status": "pass" if old == new else "fail",
            }
        )
    failed = sum(check["status"] == "fail" for check in checks)
    return {
        "manifest_type": "zer0share_tacolake_dual_run",
        "release_version": published.release_version,
        "data_version": published.data_version,
        "legacy_data_root": str(legacy.data_dir),
        "published_raw_root": str(published.data_dir),
        "published_universe_root": str(published.universe_dir),
        "network_used": False,
        "check_count": len(checks),
        "passed_checks": len(checks) - failed,
        "failed_checks": failed,
        "decision": "accepted" if failed == 0 else "rejected",
        "checks": checks,
    }
