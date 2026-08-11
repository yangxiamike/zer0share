import duckdb
import pandas as pd
from pathlib import Path

from zer0share.catalog import (
    ADJ_FACTOR_SPEC,
    BASIC_SPEC,
    DAILY_BASIC_SPEC,
    DAILY_KLINE_SPEC,
    STOCK_ST_SPEC,
    STOCK_STATUS_VENDOR_SPEC,
    STK_LIMIT_SPEC,
    SUSPEND_D_SPEC,
)
from zer0share.query import QueryContext
from zer0share.query._helpers import format_date_columns
from zer0share.query.repository import (
    BaseParquetRepository,
    DailyPartitionRepository,
    YearPartitionRepository,
    SqlFilter,
    TableSpec,
    date_range_filters,
    eq_filter,
    in_filter,
)
from zer0share.stock_status_coverage import load_stock_status_coverage
from zer0share.stock_status_integrity import verify_official_stock_st_integrity
from zer0share.security_code_resolution import (
    CANONICAL_TS_CODE,
    LEGACY_TS_CODE,
    resolve_stk_limit_codes,
    source_codes_for_research,
)

UNIVERSE_COLS = ["trade_date", "universe", "ts_code"]
UNIVERSE_ALIASES = {
    "legacy_research_base_v1": "univ_research_base",
    "legacy_trade_base_v1": "univ_trade_base",
    "univ_trade_mainboard_v1": "univ_trade_mainboard",
    "univ_trade_hs300_v1": "univ_trade_hs300",
    "univ_trade_zz500_v1": "univ_trade_zz500",
    "univ_trade_zz1000_v1": "univ_trade_zz1000",
}


def _base_repo(ctx: QueryContext, spec) -> BaseParquetRepository:
    return BaseParquetRepository(ctx, spec)


def _daily_repo(ctx: QueryContext, spec) -> DailyPartitionRepository:
    return DailyPartitionRepository(ctx, spec)


def stock_basic(ctx: QueryContext, ts_code=None, name=None, market=None,
                list_status="L", exchange=None, is_hs=None, fields=None,
                limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query stock basic info (name, market, list_status, etc.)."""
    repo = _base_repo(ctx, BASIC_SPEC)
    filters = []
    if ts_code is not None:
        filters.append(eq_filter("ts_code", ts_code, BASIC_SPEC.columns))
    if name is not None:
        filters.append(eq_filter("name", name, BASIC_SPEC.columns))
    if market is not None:
        filters.append(eq_filter("market", market, BASIC_SPEC.columns))
    if list_status is not None:
        filters.append(eq_filter("list_status", list_status, BASIC_SPEC.columns))
    if exchange is not None:
        filters.append(eq_filter("exchange", exchange, BASIC_SPEC.columns))
    if is_hs is not None:
        filters.append(eq_filter("is_hs", is_hs, BASIC_SPEC.columns))
    return repo.query(fields=fields, filters=filters, limit=limit, offset=offset)


def daily(ctx: QueryContext, ts_code=None, trade_date=None,
          start_date=None, end_date=None, fields=None,
          limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily OHLCV bar data (open, high, low, close, vol, amount)."""
    return _daily_repo(ctx, DAILY_KLINE_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def adj_factor(ctx: QueryContext, ts_code=None, trade_date=None,
               start_date=None, end_date=None, fields=None,
               limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query back-adjustment factors for split/dividend-adjusted price calculation."""
    return _daily_repo(ctx, ADJ_FACTOR_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def daily_basic(ctx: QueryContext, ts_code=None, trade_date=None,
                start_date=None, end_date=None, fields=None,
                limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily fundamental indicators (PE, PB, market cap, turnover rate, etc.)."""
    return _daily_repo(ctx, DAILY_BASIC_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def stock_st(ctx: QueryContext, ts_code=None, trade_date=None,
             start_date=None, end_date=None, fields=None,
             limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query ST/ST*/delisting-risk flag history per stock per trading day."""
    return _daily_repo(ctx, STOCK_ST_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def stock_status_vendor(ctx: QueryContext, ts_code=None, trade_date=None,
                        start_date=None, end_date=None, fields=None,
                        limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query the isolated, three-column vendor status table."""
    repo = YearPartitionRepository(ctx, STOCK_STATUS_VENDOR_SPEC)
    result = repo.query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )
    return format_date_columns(result, ["trade_date"])


def _status_source_files(ctx: QueryContext, table: str, pattern: str, *, start_date=None, end_date=None) -> tuple[list[str], bool]:
    directory = ctx.data_dir / "stock" / table
    files = sorted(directory.glob(pattern))
    if start_date is not None or end_date is not None:
        lower = start_date or "00000000"
        upper = end_date or "99999999"
        filtered = []
        for path in files:
            partition = path.parent.name
            value = partition.removeprefix("date=").removeprefix("year=")
            if value.isdigit() and lower <= value <= upper:
                filtered.append(path)
        files = filtered
    return [str(path) for path in files], bool(files)


def _normalised_code_values(ts_code) -> list[object] | None:
    if ts_code is None:
        return None
    if isinstance(ts_code, str):
        values = [item.strip() for item in ts_code.split(",") if item.strip()]
    else:
        values = [item for item in ts_code if item is not None and str(item).strip()]
    if not values:
        raise ValueError("ts_code cannot be empty")
    return values


def stock_status_daily(ctx: QueryContext, ts_code=None, trade_date=None,
                       start_date=None, end_date=None, fields=None,
                       limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Return a daily-key ST status with official-first, vendor-gap fallback.

    The daily k-line table defines the stock-date universe. Coverage is read
    from the independently approved internal ledger; official stock_st rows
    win on ledger-covered dates, vendor rows fill ledger-approved gaps, and
    all other unresolved keys remain NULL/unknown.
    """
    selected = [
        "trade_date", "ts_code", "is_st", "st_source", "st_quality"
    ] if fields is None else [f.strip() for f in fields.split(",") if f.strip()] if isinstance(fields, str) else list(fields)
    allowed = {"trade_date", "ts_code", "is_st", "st_source", "st_quality"}
    unknown = [field for field in selected if field not in allowed]
    if unknown:
        raise ValueError(f"unknown fields: {', '.join(unknown)}")
    coverage_ledger = load_stock_status_coverage(ctx.data_dir)

    date_filters = date_range_filters(
        "trade_date", trade_date, start_date, end_date,
        ["trade_date", "ts_code"],
    )
    codes = _normalised_code_values(ts_code)
    requested_start = trade_date or start_date
    requested_end = trade_date or end_date
    daily_source, daily_exists = _status_source_files(
        ctx, "daily_kline", "date=*/data.parquet", start_date=requested_start, end_date=requested_end
    )
    if not daily_exists:
        raise FileNotFoundError("daily_kline data not found; run `python main.py sync --table daily_kline` first")
    daily_dates = [Path(path).parent.name.removeprefix("date=") for path in daily_source]
    verify_official_stock_st_integrity(ctx.data_dir, coverage_ledger, daily_dates)
    official_source, official_exists = _status_source_files(
        ctx, "stock_st", "date=*/data.parquet", start_date=requested_start, end_date=requested_end
    )
    vendor_source, vendor_exists = _status_source_files(
        ctx,
        "stock_status_vendor",
        "year=*/data.parquet",
        start_date=requested_start[:4] if requested_start else None,
        end_date=requested_end[:4] if requested_end else None,
    )

    def filters_for(alias: str) -> tuple[list[str], list[object]]:
        clauses = [f"{alias}.{item.clause}" for item in date_filters]
        params = [param for item in date_filters for param in item.params]
        if codes is not None:
            clauses.append(f"{alias}.ts_code IN ({', '.join('?' for _ in codes)})")
            params.extend(codes)
        return clauses, params

    daily_clauses, daily_params = filters_for("d")
    official_clauses, official_params = filters_for("o")
    vendor_clauses, vendor_params = filters_for("v")
    daily_where = " WHERE " + " AND ".join(daily_clauses) if daily_clauses else ""
    official_where = " WHERE " + " AND ".join(official_clauses) if official_clauses else ""
    vendor_where = " WHERE " + " AND ".join(vendor_clauses) if vendor_clauses else ""
    coverage_rules = coverage_ledger["rules"]
    coverage_holes = coverage_ledger["official_hole_days"]
    coverage_start = max(requested_start or coverage_rules["official_proven_start"], coverage_rules["official_proven_start"])
    coverage_end = min(requested_end or coverage_rules["official_proven_end"], coverage_rules["official_proven_end"])
    if coverage_start <= coverage_end:
        official_coverage = (
            "SELECT strftime(day, '%Y%m%d') AS trade_date "
            "FROM generate_series(CAST(? AS DATE), CAST(? AS DATE), INTERVAL 1 DAY) AS series(day) "
            f"WHERE strftime(day, '%Y%m%d') NOT IN ({', '.join('?' for _ in coverage_holes)})"
        )
        official_coverage_params: list[object] = [
            f"{coverage_start[:4]}-{coverage_start[4:6]}-{coverage_start[6:]}",
            f"{coverage_end[:4]}-{coverage_end[4:6]}-{coverage_end[6:]}",
            *coverage_holes,
        ]
    else:
        official_coverage = (
            "SELECT CAST(NULL AS VARCHAR) AS trade_date WHERE FALSE"
        )
        official_coverage_params = []
    official_cte = (
        "SELECT CAST(o.trade_date AS VARCHAR) AS trade_date, o.ts_code, TRUE AS official_is_st "
        f"FROM read_parquet(?, hive_partitioning=true, union_by_name=true) o{official_where}"
        if official_exists else
        "SELECT CAST(NULL AS VARCHAR) AS trade_date, CAST(NULL AS VARCHAR) AS ts_code, "
        "CAST(NULL AS BOOLEAN) AS official_is_st WHERE FALSE"
    )
    vendor_cte = (
        "SELECT CAST(v.trade_date AS VARCHAR) AS trade_date, v.ts_code, "
        "CAST(v.is_st AS BOOLEAN) AS vendor_is_st "
        f"FROM read_parquet(?, hive_partitioning=true, union_by_name=true) v{vendor_where}"
        if vendor_exists else
        "SELECT CAST(NULL AS VARCHAR) AS trade_date, CAST(NULL AS VARCHAR) AS ts_code, "
        "CAST(NULL AS BOOLEAN) AS vendor_is_st WHERE FALSE"
    )
    sql = f"""
        WITH daily_keys AS (
            SELECT CAST(d.trade_date AS VARCHAR) AS trade_date, d.ts_code
            FROM read_parquet(?, hive_partitioning=true, union_by_name=true) d
            {daily_where}
        ), official_rows AS ({official_cte}),
        official_coverage AS ({official_coverage}),
        vendor_rows AS ({vendor_cte}),
        resolved AS (
            SELECT
                d.trade_date,
                d.ts_code,
                CASE
                    WHEN oc.trade_date IS NOT NULL THEN COALESCE(o.official_is_st, FALSE)
                    WHEN v.vendor_is_st IS NOT NULL THEN v.vendor_is_st
                    ELSE NULL
                END AS is_st,
                CASE
                    WHEN oc.trade_date IS NOT NULL THEN 'zer0share_stock_st'
                    WHEN v.vendor_is_st IS NOT NULL THEN 'vendor_stock_status'
                    ELSE 'unknown'
                END AS st_source,
                CASE
                    WHEN oc.trade_date IS NOT NULL THEN 'official_covered'
                    WHEN v.vendor_is_st IS NOT NULL THEN 'official_gap_fallback'
                    ELSE 'unknown'
                END AS st_quality
            FROM daily_keys d
            LEFT JOIN official_rows o USING (trade_date, ts_code)
            LEFT JOIN official_coverage oc USING (trade_date)
            LEFT JOIN vendor_rows v USING (trade_date, ts_code)
        )
        SELECT {', '.join(selected)}
        FROM resolved
        ORDER BY trade_date, ts_code
    """
    params: list[object] = [daily_source, *daily_params]
    if official_exists:
        params.extend([official_source, *official_params])
    params.extend(official_coverage_params)
    if vendor_exists:
        params.extend([vendor_source, *vendor_params])
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    if offset is not None:
        sql += " OFFSET ?"
        params.append(offset)
    with duckdb.connect() as connection:
        result = connection.execute(sql, params).fetchdf()
    return format_date_columns(result, ["trade_date"])


def suspend_d(ctx: QueryContext, ts_code=None, trade_date=None,
              start_date=None, end_date=None, fields=None,
              limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily suspension records (stock halted from trading)."""
    return _daily_repo(ctx, SUSPEND_D_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def stk_limit(ctx: QueryContext, ts_code=None, trade_date=None,
              start_date=None, end_date=None, fields=None,
              limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query daily price limits (up_limit, down_limit, pre_close) per stock."""
    return _daily_repo(ctx, STK_LIMIT_SPEC).query(
        ts_code, trade_date, start_date, end_date, fields, limit=limit, offset=offset
    )


def stk_limit_research(ctx: QueryContext, ts_code=None, trade_date=None,
                       start_date=None, end_date=None, fields=None,
                       limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query price limits with explicit historical security-code continuity."""
    output_columns = [
        "trade_date", "ts_code", "source_ts_code", "pre_close", "up_limit",
        "down_limit", "code_resolution_quality",
    ]
    selected = output_columns if fields is None else (
        [item.strip() for item in fields.split(",") if item.strip()]
        if isinstance(fields, str) else list(fields)
    )
    unknown = [item for item in selected if item not in output_columns]
    if unknown:
        raise ValueError(f"unknown fields: {', '.join(unknown)}")

    source_codes = source_codes_for_research(ts_code)
    raw = _daily_repo(ctx, STK_LIMIT_SPEC).query(
        source_codes, trade_date, start_date, end_date, STK_LIMIT_SPEC.columns
    )
    resolved = resolve_stk_limit_codes(raw)
    requested_codes = _normalised_code_values(ts_code)
    if requested_codes is not None:
        canonical_codes = {
            CANONICAL_TS_CODE if str(code) == LEGACY_TS_CODE else str(code)
            for code in requested_codes
        }
        resolved = resolved.loc[resolved["ts_code"].isin(canonical_codes)]
    if offset is not None:
        resolved = resolved.iloc[offset:]
    if limit is not None:
        resolved = resolved.iloc[:limit]
    return format_date_columns(resolved.loc[:, selected].reset_index(drop=True), ["trade_date"])


def universe(ctx: QueryContext, universe=None, ts_code=None, trade_date=None,
             start_date=None, end_date=None, fields=None,
             limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query universe membership snapshots (which stocks belong to which universe on each date)."""
    published = ctx.universe_dir is not None
    universe_ctx = QueryContext(ctx.universe_dir) if published else ctx
    repo = _base_repo(
        universe_ctx,
        TableSpec(
            name="universe",
            path_parts=() if published else ("stock", "universe"),
            columns=UNIVERSE_COLS,
            parquet_pattern="*/date=*/data.parquet" if published else "name=*/date=*/data.parquet",
            sync_table="build-universe",
            order_by="universe, ts_code, trade_date",
            hive_partitioning=True,
            union_by_name=True,
        ),
    )
    filters: list[SqlFilter] = []
    if universe is not None:
        filters.append(eq_filter("universe", UNIVERSE_ALIASES.get(universe, universe), UNIVERSE_COLS))
    if ts_code is not None:
        filters.append(in_filter("ts_code", ts_code, UNIVERSE_COLS))
    filters.extend(date_range_filters("trade_date", trade_date, start_date, end_date, UNIVERSE_COLS))
    df = repo.query(fields=fields, filters=filters, limit=limit, offset=offset)
    if universe in UNIVERSE_ALIASES and "universe" in df.columns:
        df["universe"] = universe
    return format_date_columns(df, ["trade_date"])


def pro_bar(ctx: QueryContext, ts_code: str, start_date=None, end_date=None,
            asset: str = "E", adj=None, freq: str = "D", trade_date=None,
            ma=None, limit: int | None = None, offset: int | None = None) -> pd.DataFrame:
    """Query adjusted OHLCV bars; adj='qfq' for forward-adjusted, 'hfq' for back-adjusted."""
    if asset != "E":
        raise NotImplementedError("local pro_bar currently only supports asset='E'")
    if freq != "D":
        raise NotImplementedError("local pro_bar currently only supports freq='D'")
    if ma:
        raise NotImplementedError("local pro_bar does not support ma yet")
    if adj not in (None, "qfq", "hfq"):
        raise ValueError("adj must be one of None, 'qfq', or 'hfq'")

    daily_df = daily(ctx, ts_code=ts_code, trade_date=trade_date,
                     start_date=start_date, end_date=end_date)
    if adj is None or daily_df.empty:
        result = daily_df
    else:
        factors = adj_factor(ctx, ts_code=ts_code, trade_date=trade_date,
                             start_date=start_date, end_date=end_date)
        if factors.empty:
            result = daily_df.iloc[0:0].copy()
        else:
            result = daily_df.merge(
                factors[["ts_code", "trade_date", "adj_factor"]],
                on=["ts_code", "trade_date"], how="left",
            ).sort_values(["ts_code", "trade_date"])
            result["adj_factor"] = result.groupby("ts_code")["adj_factor"].bfill()
            result = result.dropna(subset=["adj_factor"])
            if result.empty:
                result = daily_df.iloc[0:0].copy()
            else:
                price_columns = ["open", "high", "low", "close", "pre_close"]
                if adj == "qfq":
                    base_factor = result.groupby("ts_code")["adj_factor"].transform("last")
                    multiplier = result["adj_factor"] / base_factor
                else:
                    multiplier = result["adj_factor"]
                for col in price_columns:
                    result[col] = (result[col] * multiplier).round(2)
                result["change"] = (result["close"] - result["pre_close"]).round(2)
                result["pct_chg"] = (result["change"] / result["pre_close"] * 100).round(2)
                result = result.drop(columns=["adj_factor"])

    if offset is not None:
        result = result.iloc[offset:]
    if limit is not None:
        result = result.iloc[:limit]
    return result
