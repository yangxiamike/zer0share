"""Reproducible, local input-panel export for the industry fund radar."""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from zer0share.api import LocalPro
from zer0share.storage import write_universe
from zer0share.universe import build_universe_detail


@dataclass(frozen=True)
class RadarExportQuality:
    report_date: str
    start_date: str
    end_date: str
    trading_days: int
    research_universe_stocks: int
    expected_stock_days: int
    exported_stock_days: int
    row_coverage: float
    missing_stock_days: int
    raw_moneyflow_rows: int
    active_sw_mapping_rows: int
    duplicate_active_sw_mappings_removed: int
    universe_stocks_with_names: int
    universe_stocks_missing_names: int


def _active_sw_mapping(pro: LocalPro, report_date: str) -> tuple[pd.DataFrame, int]:
    """Return one active Shenwan mapping per stock for the report date.

    ZeroShare stores both SW2014 and SW2021 source snapshots.  A report must
    not double count stocks, so ties are deterministically resolved by the
    newest effective date and then industry codes.  The removal count is
    recorded in the quality sidecar for review.
    """
    members = pro.index_member_all(fields="l1_code,l1_name,l2_code,l2_name,ts_code,in_date,out_date,is_new")
    if members.empty:
        return members, 0
    # Parquet may infer the effective-date columns as nullable integers.
    # Convert before filling so an open-ended membership never attempts to
    # insert a string sentinel into an IntegerArray.
    start = members["in_date"].astype("string").fillna("00000000")
    end = members["out_date"].astype("string").fillna("99991231")
    active = members[(start <= report_date) & (end > report_date)].copy()
    active["in_date"] = active["in_date"].astype("string").fillna("00000000")
    active = active.sort_values(
        ["ts_code", "in_date", "l1_code", "l2_code"],
        ascending=[True, False, True, True],
    )
    duplicate_removed = int(active.duplicated("ts_code", keep="first").sum())
    return active.drop_duplicates("ts_code", keep="first"), duplicate_removed


def build_industry_radar_universe(data_dir: Path, report_date: str) -> int:
    """Build only the frozen research universe needed by a radar report.

    The general universe command also builds index-specific trading pools and
    therefore requires index-weight history.  Industry radar intentionally
    depends only on the research-base eligibility rules, so this focused
    builder avoids adding unrelated data requirements to a historical report.
    """
    trade_date = dt.datetime.strptime(report_date, "%Y%m%d").date()
    detail = build_universe_detail(Path(data_dir), trade_date)
    selected = (
        detail.loc[detail["in_research_base"], ["trade_date", "ts_code"]]
        .sort_values("ts_code", kind="stable")
        .assign(universe="univ_research_base")
        .loc[:, ["trade_date", "universe", "ts_code"]]
        .reset_index(drop=True)
    )
    if selected.empty:
        raise ValueError(f"univ_research_base is empty for {report_date}")
    write_universe(
        Path(data_dir),
        "univ_research_base",
        report_date,
        selected,
    )
    return len(selected)


def export_industry_radar_panel(
    data_dir: Path,
    start_date: str,
    end_date: str,
    report_date: str,
    output_dir: Path,
) -> RadarExportQuality:
    """Export the report's real, reviewable stock-day input panel.

    The export uses the report-date ``univ_research_base`` membership for the
    complete historical window.  This prevents changing eligibility from
    leaking stocks outside the specified research universe into the scores.
    Tushare moneyflow is stored market-wide because its API is date-scoped;
    this export immediately filters it to that universe.
    """
    data_dir = Path(data_dir)
    output_dir = Path(output_dir)
    pro = LocalPro(data_dir)

    calendar = pro.trade_cal(
        exchange="SSE", start_date=start_date, end_date=end_date, is_open=True,
        fields="cal_date",
    )
    dates = calendar["cal_date"].astype(str).tolist()
    if not dates:
        raise ValueError("no SSE trading days in requested radar window")
    if report_date not in set(dates):
        raise ValueError("report_date must be an SSE trading day inside the requested window")

    universe = pro.universe(
        universe="univ_research_base", trade_date=report_date, fields="ts_code",
    )
    codes = sorted(universe["ts_code"].dropna().unique().tolist())
    if not codes:
        raise ValueError(f"univ_research_base is empty for {report_date}")

    # ``stock_basic`` is the local, synchronized source of record for a
    # security's Chinese display name.  Keep a missing name missing rather
    # than deriving one from its code or industry membership: downstream
    # reports can then surface the data-quality issue without inventing a
    # label.  Basic is a snapshot table, so one row per ts_code is required
    # for an unambiguous report export.
    stock_names = pro.stock_basic(list_status=None, fields="ts_code,name")
    stock_names = stock_names[stock_names["ts_code"].isin(codes)].copy()
    if stock_names.duplicated("ts_code").any():
        raise ValueError("stock_basic contains duplicate ts_code rows")
    stock_names = stock_names.rename(columns={"name": "stock_name"})
    named_codes = set(
        stock_names.loc[
            stock_names["stock_name"].notna() & stock_names["stock_name"].astype(str).str.strip().ne(""),
            "ts_code",
        ]
    )

    mapping, duplicates_removed = _active_sw_mapping(pro, report_date)
    if mapping.empty:
        raise ValueError("no active Shenwan mapping found for report date")

    # The three source tables are all date-partitioned.  Joining first limits
    # the persisted report input to the declared research universe only.
    flow = pro.moneyflow(start_date=start_date, end_date=end_date)
    raw_moneyflow_rows = len(flow)
    flow = flow[flow["ts_code"].isin(codes)].copy()
    daily = pro.daily(
        ts_code=codes, start_date=start_date, end_date=end_date,
        fields="ts_code,trade_date,close,amount",
    )
    basic = pro.daily_basic(
        ts_code=codes, start_date=start_date, end_date=end_date,
        fields="ts_code,trade_date,circ_mv",
    )
    panel = (
        flow.merge(daily, on=["ts_code", "trade_date"], how="inner", validate="one_to_one")
        .merge(basic, on=["ts_code", "trade_date"], how="inner", validate="one_to_one")
        .merge(mapping[["ts_code", "l1_code", "l1_name", "l2_code", "l2_name"]], on="ts_code", how="inner", validate="many_to_one")
        .merge(stock_names, on="ts_code", how="left", validate="many_to_one")
    )
    panel["inst_net_flow"] = (
        panel["buy_lg_amount"] - panel["sell_lg_amount"]
        + panel["buy_elg_amount"] - panel["sell_elg_amount"]
    )
    # Tushare daily/daily moneyflow amounts are in thousand yuan, while
    # daily_basic.circ_mv is in ten-thousand yuan.  Normalize market value to
    # thousand yuan before the report computes flow-to-market-value strength.
    panel["circ_mv"] = panel["circ_mv"] * 10.0
    columns = [
        "trade_date", "ts_code", "stock_name", "l1_code", "l1_name", "l2_code", "l2_name",
        "inst_net_flow", "buy_lg_amount", "sell_lg_amount", "buy_elg_amount", "sell_elg_amount",
        "net_mf_amount", "amount", "circ_mv", "close",
    ]
    panel = panel[columns].sort_values(["trade_date", "ts_code"]).reset_index(drop=True)

    expected = len(dates) * len(codes)
    exported = len(panel)
    quality = RadarExportQuality(
        report_date=report_date, start_date=start_date, end_date=end_date,
        trading_days=len(dates), research_universe_stocks=len(codes),
        expected_stock_days=expected, exported_stock_days=exported,
        row_coverage=(exported / expected if expected else 0.0),
        missing_stock_days=expected - exported, raw_moneyflow_rows=raw_moneyflow_rows,
        active_sw_mapping_rows=len(mapping),
        duplicate_active_sw_mappings_removed=duplicates_removed,
        universe_stocks_with_names=len(named_codes),
        universe_stocks_missing_names=len(codes) - len(named_codes),
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    panel.to_parquet(output_dir / "industry_radar_panel.parquet", index=False)
    (output_dir / "industry_radar_quality.json").write_text(
        json.dumps(asdict(quality), ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return quality
