import datetime as dt
import os
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from loguru import logger

from zer0share.storage import read_trade_cal, write_universe
from zer0share.query import QueryContext
from zer0share.query import stock as stock_query
from zer0share.security_code_resolution import resolve_stk_limit_codes


FIRST_UNIVERSE_DATE = dt.date(2016, 1, 1)
HISTORICAL_UNIVERSE_START = dt.date(2009, 1, 5)
HISTORICAL_UNIVERSE_END = dt.date(2013, 1, 3)
PROGRESS_INTERVAL = 50
BASE_UNIVERSES = ("univ_research_base", "univ_trade_base")
TRADE_MAINBOARD_UNIVERSE = "univ_trade_mainboard"
MAINBOARD_EXCHANGES = frozenset({"SSE", "SZSE"})
INDEX_UNIVERSES = {
    "univ_trade_hs300": "399300.SZ",
    "univ_trade_zz500": "000905.SH",
    "univ_trade_zz1000": "000852.SH",
}
UNIVERSE_NAMES = (*BASE_UNIVERSES, TRADE_MAINBOARD_UNIVERSE, *INDEX_UNIVERSES.keys())


def build_universes_range(
    data_dir: str | Path,
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    incremental: bool = True,
    *,
    historical_backfill: bool = False,
) -> dict[str, object]:
    data_path = Path(data_dir)
    end = end_date or _latest_complete_source_date(data_path)
    start = start_date or _default_range_start(data_path, end, incremental)
    if start > end:
        if start_date is not None:
            raise ValueError("start_date must be on or before end_date")
        logger.info(f"build_universe 已是最新，无需构建，已覆盖到 {end}")
        return {
            "start_date": end,
            "end_date": end,
            "trading_days": 0,
            "built_days": 0,
            "skipped_days": 0,
            "counts": {name: 0 for name in UNIVERSE_NAMES},
        }

    trading_days = _open_trading_days(data_path, start, end)
    counts = {name: 0 for name in UNIVERSE_NAMES}
    built_days = 0
    skipped_days = 0

    logger.info(
        f"build_universe 同步开始: {start} ~ {end}, 共 {len(trading_days)} 个交易日"
    )
    for processed, trade_date in enumerate(trading_days, start=1):
        if incremental and not historical_backfill and _universe_partitions_exist(
            data_path, trade_date, allow_empty=historical_backfill
        ):
            skipped_days += 1
            if _should_log_progress(processed, len(trading_days)):
                _log_range_progress(
                    processed, len(trading_days), trade_date, built_days, skipped_days
                )
            continue
        day_counts = build_universes(
            data_path, trade_date, historical_backfill=historical_backfill
        )
        for name, count in day_counts.items():
            counts[name] += count
        built_days += 1
        if _should_log_progress(processed, len(trading_days)):
            _log_range_progress(
                processed, len(trading_days), trade_date, built_days, skipped_days
            )

    logger.info(
        f"build_universe 同步完成: 构建 {built_days} 天, "
        f"跳过已存在 {skipped_days} 天, 共 {len(trading_days)} 个交易日"
    )

    return {
        "start_date": start,
        "end_date": end,
        "trading_days": len(trading_days),
        "built_days": built_days,
        "skipped_days": skipped_days,
        "counts": counts,
    }


def build_universes(
    data_dir: str | Path,
    trade_date: dt.date,
    *,
    return_report: bool = False,
    historical_backfill: bool = False,
) -> dict[str, int] | dict[str, object]:
    data_path = Path(data_dir)
    detail = build_universe_detail(
        data_path, trade_date, historical_backfill=historical_backfill
    )
    mainboard_mask = (
        detail["in_trade_base"]
        & detail["market"].astype(str).eq("主板")
        & detail["exchange"].isin(MAINBOARD_EXCHANGES)
    )
    outputs = {
        "univ_research_base": detail.loc[detail["in_research_base"], ["trade_date", "ts_code"]],
        "univ_trade_base": detail.loc[detail["in_trade_base"], ["trade_date", "ts_code"]],
        TRADE_MAINBOARD_UNIVERSE: detail.loc[mainboard_mask, ["trade_date", "ts_code"]],
    }

    index_statuses: dict[str, dict[str, object]] = {}
    for universe_name, index_code in INDEX_UNIVERSES.items():
        index_state = _index_members_asof(data_path, index_code, trade_date)
        index_statuses[universe_name] = index_state
        if index_state["status"] == "missing":
            raise RuntimeError(
                f"index_weight has no observations for {index_code}; "
                "cannot distinguish missing data from a not-effective period"
            )
        members = index_state["members"]
        mask = detail["in_trade_base"] & detail["ts_code"].isin(members)
        outputs[universe_name] = detail.loc[mask, ["trade_date", "ts_code"]]

    counts = {name: len(df) for name, df in outputs.items()}
    _guard_against_empty_base_universe(
        trade_date, detail, counts, historical_backfill=historical_backfill
    )

    diagnostics = _build_daily_diagnostics(detail, counts)
    for name, df in outputs.items():
        result = df.assign(universe=name).loc[:, ["trade_date", "universe", "ts_code"]]
        if historical_backfill:
            _write_universe_immutable(data_path, name, trade_date, result)
        else:
            write_universe(data_path, name, trade_date, result)
    logger.info(
        "build_universe 单日完成: "
        f"{trade_date}, "
        + ", ".join(f"{name}={count}" for name, count in counts.items())
        + ", "
        + ", ".join(f"{name}={value}" for name, value in diagnostics.items())
    )
    if return_report:
        public_index_statuses = {
            name: {key: value for key, value in state.items() if key != "members"}
            for name, state in index_statuses.items()
        }
        return {
            "counts": counts,
            "diagnostics": diagnostics,
            "index_status": public_index_statuses,
        }
    return counts

def _open_trading_days(data_dir: Path, start: dt.date, end: dt.date) -> list[dt.date]:
    trade_cal = read_trade_cal(data_dir, "SSE")
    if trade_cal.empty:
        raise FileNotFoundError(
            "SSE trade_cal data not found; run `python main.py sync --table trade_cal` first"
        )
    cal_dates = pd.to_datetime(trade_cal["cal_date"], format="%Y%m%d").dt.date
    mask = (
        (cal_dates >= start)
        & (cal_dates <= end)
        & trade_cal["is_open"]
    )
    return sorted(cal_dates[mask].tolist())


def _universe_partitions_exist(
    data_dir: Path, trade_date: dt.date, *, allow_empty: bool = False
) -> bool:
    date_part = f"date={trade_date.strftime('%Y%m%d')}"
    paths = [
        data_dir / "stock" / "universe" / f"name={name}" / date_part / "data.parquet"
        for name in UNIVERSE_NAMES
    ]
    if allow_empty:
        return all(_is_readable_universe_partition(path) for path in paths)
    return all(_is_nonempty_universe_partition(path) for path in paths)


def _latest_complete_source_date(data_dir: Path) -> dt.date:
    required_tables = ("daily_kline", "daily_basic", "stock_st", "suspend_d", "stk_limit")
    available_dates = [_partition_dates(data_dir / "stock" / table_name) for table_name in required_tables]
    if any(not dates for dates in available_dates):
        missing = [
            table_name
            for table_name, dates in zip(required_tables, available_dates)
            if not dates
        ]
        raise FileNotFoundError(
            f"required data not found for {', '.join(missing)}; "
            "run `python main.py sync --all` first"
        )
    common_dates = set.intersection(*available_dates)
    if not common_dates:
        raise FileNotFoundError(
            "no common date found across required daily tables; "
            "sync daily_kline, daily_basic, stock_st, suspend_d, and stk_limit first"
        )
    return max(common_dates)


def _default_range_start(data_dir: Path, end: dt.date, incremental: bool) -> dt.date:
    if not incremental:
        return FIRST_UNIVERSE_DATE
    latest_universe_date = _latest_complete_universe_date(data_dir)
    if latest_universe_date is None:
        return FIRST_UNIVERSE_DATE

    next_days = _open_trading_days(
        data_dir, latest_universe_date + dt.timedelta(days=1), end
    )
    return next_days[0] if next_days else end + dt.timedelta(days=1)


def _latest_complete_universe_date(data_dir: Path) -> dt.date | None:
    base_dates = [
        _partition_dates(
            data_dir / "stock" / "universe" / f"name={name}",
            require_nonempty=True,
        )
        for name in (*BASE_UNIVERSES, TRADE_MAINBOARD_UNIVERSE)
    ]
    if any(not dates for dates in base_dates):
        return None
    common_dates = set.intersection(*base_dates)
    complete_dates = [
        trade_date
        for trade_date in common_dates
        if _universe_partitions_exist(data_dir, trade_date)
    ]
    return max(complete_dates) if complete_dates else None


def _partition_dates(table_dir: Path, require_nonempty: bool = False) -> set[dt.date]:
    if not table_dir.exists():
        return set()
    dates = set()
    for path in table_dir.glob("date=*/data.parquet"):
        if require_nonempty and pd.read_parquet(path, columns=["ts_code"]).empty:
            continue
        value = path.parent.name.removeprefix("date=")
        try:
            dates.add(pd.to_datetime(value, format="%Y%m%d").date())
        except ValueError:
            continue
    return dates


def _should_log_progress(processed: int, total: int) -> bool:
    return total > 0 and (processed == total or processed % PROGRESS_INTERVAL == 0)


def _log_range_progress(
    processed: int,
    total: int,
    trade_date: dt.date,
    built_days: int,
    skipped_days: int,
) -> None:
    percent = processed / total * 100
    logger.info(
        f"build_universe 同步进度: {processed}/{total} ({percent:.1f}%), "
        f"当前日期 {trade_date}, 构建 {built_days} 天, 跳过已存在 {skipped_days} 天"
    )


def build_universe_detail(
    data_dir: str | Path,
    trade_date: dt.date,
    *,
    historical_backfill: bool = False,
) -> pd.DataFrame:
    data_path = Path(data_dir)
    basic = _read_basic(data_path)
    daily_today = _read_daily_table(data_path, "daily_kline", trade_date)
    daily_basic = _read_daily_table(data_path, "daily_basic", trade_date)
    if historical_backfill:
        stock_status = stock_query.stock_status_daily(
            QueryContext(data_path),
            trade_date=trade_date.strftime("%Y%m%d"),
            fields="trade_date,ts_code,is_st,st_quality",
        )
    else:
        stock_status = _read_daily_table(data_path, "stock_st", trade_date)
    suspend_d = _read_daily_table(data_path, "suspend_d", trade_date)
    stk_limit = _read_daily_table(data_path, "stk_limit", trade_date)
    if historical_backfill:
        stk_limit = resolve_stk_limit_codes(stk_limit)
    avg_amount = _rolling_avg_amount_20d(data_path, trade_date)

    df = basic.merge(daily_today, on="ts_code", how="left", suffixes=("", "_daily"))
    df = df.merge(daily_basic[["ts_code", "total_mv"]], on="ts_code", how="left")
    df = df.merge(avg_amount, on="ts_code", how="left")
    df = df.merge(stk_limit[["ts_code", "up_limit", "down_limit"]], on="ts_code", how="left")

    df["trade_date"] = trade_date
    trade_ts = pd.Timestamp(trade_date)
    df["is_a_share_common"] = _is_a_share_common(
        df, include_bj=not historical_backfill
    )
    list_date = pd.to_datetime(df["list_date"], errors="coerce")
    delist_date = pd.to_datetime(df["delist_date"], errors="coerce")
    df["is_listed"] = list_date <= trade_ts
    df["is_not_delisted"] = delist_date.isna() | (delist_date > trade_ts)
    df["is_old_enough"] = list_date <= trade_ts - pd.Timedelta(days=183)
    if historical_backfill:
        status = stock_status[["ts_code", "is_st", "st_quality"]].rename(
            columns={"is_st": "resolved_is_st"}
        )
        df = df.merge(status, on="ts_code", how="left")
        df["has_known_st_status"] = df["resolved_is_st"].notna()
        df["is_st"] = df["resolved_is_st"].fillna(False).astype(bool)
    else:
        df["has_known_st_status"] = True
        df["is_st"] = df["ts_code"].isin(set(stock_status["ts_code"]))
    df["is_suspended"] = df["ts_code"].isin(set(suspend_d["ts_code"]))
    df["has_amount_liquidity"] = df["avg_amount_20d"] >= 10000
    df["passes_research_mv"] = _not_bottom_market_cap(df, 0.02)
    df["passes_trade_mv"] = _not_bottom_market_cap(df, 0.05)
    df["has_valid_price_limits"] = _has_valid_price_limits(df)
    df["is_one_price_up_limit"] = _is_one_price_limit(df, "up_limit")
    df["is_one_price_down_limit"] = _is_one_price_limit(df, "down_limit")

    df["in_research_base"] = (
        df["is_a_share_common"]
        & df["is_listed"]
        & df["is_not_delisted"]
        & df["has_known_st_status"]
        & ~df["is_st"]
        & df["is_old_enough"]
        & df["has_amount_liquidity"]
        & df["passes_research_mv"]
    )
    df["in_trade_base"] = (
        df["in_research_base"]
        & ~df["is_suspended"]
        & df["has_valid_price_limits"]
        & ~df["is_one_price_up_limit"]
        & ~df["is_one_price_down_limit"]
        & df["passes_trade_mv"]
    )
    return df


def _guard_against_empty_base_universe(
    trade_date: dt.date,
    detail: pd.DataFrame,
    counts: dict[str, int],
    *,
    historical_backfill: bool = False,
) -> None:
    base_counts = {
        "research_base_rows": counts["univ_research_base"],
        "trade_base_rows": counts["univ_trade_base"],
        "trade_mainboard_rows": counts[TRADE_MAINBOARD_UNIVERSE],
    }
    if all(count > 0 for count in base_counts.values()):
        return
    if historical_backfill and int(detail["avg_amount_20d"].notna().sum()) == 0:
        return

    diagnostics = {
        "rows": len(detail),
        "daily_kline_rows": int(detail["amount"].notna().sum()),
        "daily_basic_rows": int(detail["total_mv"].notna().sum()),
        "avg_amount_20d_rows": int(detail["avg_amount_20d"].notna().sum()),
        "liquidity_rows": int(detail["has_amount_liquidity"].sum()),
        "listed_rows": int((detail["is_listed"] & detail["is_not_delisted"]).sum()),
        **base_counts,
    }
    payload = ", ".join(f"{key}={value}" for key, value in diagnostics.items())
    raise RuntimeError(
        f"build_universe produced empty base universe for {trade_date}: {payload}"
    )



def _is_nonempty_universe_partition(path: Path) -> bool:
    if not path.exists():
        return False
    if pd.read_parquet(path, columns=["ts_code"]).empty:
        logger.warning(f"build_universe 检测到空分区，视为未完成: {path}")
        return False
    return True


def _is_readable_universe_partition(path: Path) -> bool:
    if not path.is_file():
        return False
    try:
        columns = set(pd.read_parquet(path).columns)
    except (OSError, ValueError):
        return False
    return {"trade_date", "universe", "ts_code"}.issubset(columns)


def _write_universe_immutable(
    data_dir: Path,
    universe_name: str,
    trade_date: dt.date,
    result: pd.DataFrame,
) -> None:
    date_value = trade_date.strftime("%Y%m%d")
    target = (
        data_dir / "stock" / "universe" / f"name={universe_name}"
        / f"date={date_value}" / "data.parquet"
    )
    expected = result.copy()
    expected["trade_date"] = date_value
    expected = expected.sort_values(["trade_date", "universe", "ts_code"]).reset_index(drop=True)
    if target.exists():
        actual = pd.read_parquet(target).loc[:, expected.columns]
        actual["trade_date"] = pd.to_datetime(actual["trade_date"]).dt.strftime("%Y%m%d")
        actual = actual.sort_values(["trade_date", "universe", "ts_code"]).reset_index(drop=True)
        if actual.equals(expected):
            return
        raise RuntimeError(f"historical universe partition conflict: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.with_name(f"data.parquet.staging-{os.getpid()}")
    try:
        expected.to_parquet(staging, index=False)
        pd.read_parquet(staging)
        staging.replace(target)
    finally:
        if staging.exists():
            staging.unlink()


def _read_basic(data_dir: Path) -> pd.DataFrame:
    path = data_dir / "stock" / "basic" / "data.parquet"
    if not path.exists():
        raise FileNotFoundError("basic data not found; run `python main.py sync --table basic` first")
    return pd.read_parquet(path)


def _read_daily_table(data_dir: Path, table_name: str, trade_date: dt.date) -> pd.DataFrame:
    path = data_dir / "stock" / table_name / f"date={trade_date.strftime('%Y%m%d')}" / "data.parquet"
    if not path.exists():
        raise FileNotFoundError(
            f"{table_name} data not found for {trade_date}; "
            f"run `python main.py sync --table {table_name} --start-date {trade_date} --end-date {trade_date}` first"
        )
    return pd.read_parquet(path)


def _rolling_avg_amount_20d(data_dir: Path, trade_date: dt.date) -> pd.DataFrame:
    table_dir = data_dir / "stock" / "daily_kline"
    if not table_dir.exists():
        raise FileNotFoundError("daily_kline data not found; run `python main.py sync --table daily_kline` first")

    start = trade_date - dt.timedelta(days=90)
    pattern = table_dir / "date=*" / "data.parquet"
    sql = """
        SELECT ts_code, trade_date, amount
        FROM read_parquet(?, hive_partitioning=true)
        WHERE replace(CAST(trade_date AS VARCHAR), '-', '') >= ?
          AND replace(CAST(trade_date AS VARCHAR), '-', '') <= ?
        ORDER BY ts_code, trade_date
    """
    daily = duckdb.connect().execute(
        sql, [str(pattern), start.strftime("%Y%m%d"), trade_date.strftime("%Y%m%d")]
    ).fetchdf()
    if daily.empty:
        return pd.DataFrame(columns=["ts_code", "avg_amount_20d"])
    tail = daily.groupby("ts_code", group_keys=False).tail(20)
    stats = tail.groupby("ts_code").agg(avg_amount_20d=("amount", "mean"), obs=("amount", "count"))
    stats = stats.loc[stats["obs"] >= 20, ["avg_amount_20d"]].reset_index()
    return stats


def _index_members_asof(
    data_dir: Path, index_code: str, trade_date: dt.date
) -> dict[str, object]:
    table_dir = data_dir / "index" / "index_weight"
    if not table_dir.exists():
        raise FileNotFoundError("index_weight data not found; run `python main.py sync --table index_weight` first")
    index_dir = table_dir / f"index_code={index_code}"
    dates = _partition_dates(index_dir)
    if not dates:
        return {"status": "missing", "source_date": None, "effective_date": None, "members": set()}
    effective_date = min(dates)
    eligible_dates = [value for value in dates if value <= trade_date]
    if not eligible_dates:
        return {
            "status": "not_effective",
            "source_date": None,
            "effective_date": effective_date,
            "members": set(),
        }
    source_date = max(eligible_dates)
    path = index_dir / f"date={source_date.strftime('%Y%m%d')}" / "data.parquet"
    members = set(pd.read_parquet(path, columns=["con_code"])["con_code"])
    if not members:
        return {
            "status": "missing",
            "source_date": source_date,
            "effective_date": effective_date,
            "members": set(),
        }
    return {
        "status": "ready",
        "source_date": source_date,
        "effective_date": effective_date,
        "members": members,
    }


def _latest_index_members(data_dir: Path, index_code: str, trade_date: dt.date) -> set[str]:
    return _index_members_asof(data_dir, index_code, trade_date)["members"]


def _is_a_share_common(df: pd.DataFrame, *, include_bj: bool = True) -> pd.Series:
    symbol = df["symbol"].astype(str)
    ts_code = df["ts_code"].astype(str)
    suffixes = (".SH", ".SZ", ".BJ") if include_bj else (".SH", ".SZ")
    is_a_suffix = ts_code.str.endswith(suffixes)
    is_b_share = symbol.str.startswith(("200", "900"))
    is_cdr = df["market"].astype(str).str.upper().eq("CDR")
    return is_a_suffix & ~is_b_share & ~is_cdr


def _not_bottom_market_cap(df: pd.DataFrame, pct: float) -> pd.Series:
    valid = df["total_mv"].notna()
    result = pd.Series(False, index=df.index)
    if not valid.any():
        return result
    ranks = df.loc[valid, "total_mv"].rank(method="first", ascending=True)
    cutoff = int(len(ranks) * pct)
    result.loc[valid] = ranks > cutoff
    return result


def _has_valid_price_limits(df: pd.DataFrame) -> pd.Series:
    up = pd.to_numeric(df["up_limit"], errors="coerce")
    down = pd.to_numeric(df["down_limit"], errors="coerce")
    return (
        up.notna()
        & down.notna()
        & np.isfinite(up)
        & np.isfinite(down)
        & up.gt(0)
        & down.gt(0)
        & down.lt(up)
    )


def _build_daily_diagnostics(
    detail: pd.DataFrame, counts: dict[str, int]
) -> dict[str, int]:
    research = detail["in_research_base"]
    observable_core = (
        detail["is_a_share_common"]
        & detail["is_listed"]
        & detail["is_not_delisted"]
        & detail["amount"].notna()
    )
    after_suspend = research & ~detail["is_suspended"]
    after_valid_limits = after_suspend & detail["has_valid_price_limits"]
    after_up_limit = after_valid_limits & ~detail["is_one_price_up_limit"]
    after_down_limit = after_up_limit & ~detail["is_one_price_down_limit"]
    return {
        "stock_rows": len(detail),
        "daily_kline_rows": int(detail["amount"].notna().sum()),
        "daily_basic_rows": int(detail["total_mv"].notna().sum()),
        "avg_amount_20d_rows": int(detail["avg_amount_20d"].notna().sum()),
        "valid_limit_rows": int(detail["has_valid_price_limits"].sum()),
        "excluded_st": int(detail["is_st"].sum()),
        "excluded_unknown_st": int(
            (observable_core & ~detail["has_known_st_status"]).sum()
        ),
        "excluded_suspended": int((research & detail["is_suspended"]).sum()),
        "excluded_invalid_limit": int((after_suspend & ~detail["has_valid_price_limits"]).sum()),
        "excluded_one_price_up": int((after_valid_limits & detail["is_one_price_up_limit"]).sum()),
        "excluded_one_price_down": int((after_up_limit & detail["is_one_price_down_limit"]).sum()),
        "excluded_trade_mv": int((after_down_limit & ~detail["passes_trade_mv"]).sum()),
        "research_base_rows": counts["univ_research_base"],
        "trade_base_rows": counts["univ_trade_base"],
        "trade_mainboard_rows": counts[TRADE_MAINBOARD_UNIVERSE],
    }


def _is_one_price_limit(df: pd.DataFrame, limit_column: str) -> pd.Series:
    price_cols = ["open", "high", "low", "close"]
    same_price = df[price_cols].nunique(axis=1, dropna=False) == 1
    at_limit = (df["close"] - df[limit_column]).abs() < 0.01
    return same_price & at_limit
