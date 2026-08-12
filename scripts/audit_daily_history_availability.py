"""Produce the evidence bundle for the 2009-2026 daily-history backfill."""

from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from zer0share import pro_api  # noqa: E402
from zer0share.config import load_config  # noqa: E402
from zer0share.schema import (  # noqa: E402
    ADJ_FACTOR_COLS,
    DAILY_BASIC_COLS,
    DAILY_COLS,
    STK_LIMIT_COLS,
    SUSPEND_D_COLS,
)
from zer0share.storage import read_trade_cal  # noqa: E402

START = "20090105"
END = "20260807"
TABLES = {
    "daily_kline": DAILY_COLS,
    "adj_factor": ADJ_FACTOR_COLS,
    "daily_basic": DAILY_BASIC_COLS,
    "stk_limit": STK_LIMIT_COLS,
    "suspend_d": SUSPEND_D_COLS,
}
KEY_TABLES = ("adj_factor", "daily_basic", "stk_limit")
KEY_DATES = ("20090105", "20091009", "20100104", "20130131", "20160809", "20160810", "20260807")


def _date_text(column: str) -> str:
    return f"replace(CAST({column} AS VARCHAR), '-', '')"


def _sql_path(path: Path) -> str:
    return str(path).replace("\\", "/").replace("'", "''")


def _partition_dates(table_dir: Path) -> set[str]:
    return {
        path.parent.name.removeprefix("date=")
        for path in table_dir.glob("date=*/data.parquet")
    }


def _schema_audit(table_dir: Path, expected: list[str]) -> dict[str, object]:
    signatures: Counter[tuple[tuple[str, str], ...]] = Counter()
    errors = []
    for path in table_dir.glob("date=*/data.parquet"):
        try:
            schema = pq.ParquetFile(path).schema_arrow
            signature = tuple((field.name, str(field.type)) for field in schema)
            signatures[signature] += 1
        except Exception as exc:
            errors.append({"path": str(path), "error": f"{type(exc).__name__}: {exc}"})
    expected_columns = tuple(expected)
    bad_signatures = [
        {"columns": [name for name, _ in signature], "types": [kind for _, kind in signature], "files": count}
        for signature, count in signatures.items()
        if tuple(name for name, _ in signature) != expected_columns
    ]
    return {
        "signature_count": len(signatures),
        "signatures": [
            {"columns": [name for name, _ in signature], "types": [kind for _, kind in signature], "files": count}
            for signature, count in signatures.items()
        ],
        "column_drift": bad_signatures,
        "read_errors": errors,
    }


def _table_summary(con: duckdb.DuckDBPyConnection, data_dir: Path, name: str, expected_days: set[str]) -> dict[str, object]:
    pattern = data_dir / "stock" / name / "date=*" / "data.parquet"
    sql = f"""
        SELECT
            min({_date_text('trade_date')}) AS first_date,
            max({_date_text('trade_date')}) AS last_date,
            count(DISTINCT {_date_text('trade_date')}) AS data_dates,
            count(*) AS rows,
            count(*) FILTER (WHERE ts_code IS NULL OR trade_date IS NULL) AS null_keys,
            count(*) - count(DISTINCT concat(ts_code, '|', {_date_text('trade_date')})) AS duplicate_keys
        FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
        WHERE {_date_text('trade_date')} BETWEEN ? AND ?
    """
    row = con.execute(sql, [str(pattern), START, END]).fetchdf().iloc[0].to_dict()
    partitions = _partition_dates(data_dir / "stock" / name)
    range_partitions = {value for value in partitions if START <= value <= END}
    schema = _schema_audit(data_dir / "stock" / name, TABLES[name])
    return {
        "first_date": row["first_date"],
        "last_date": row["last_date"],
        "data_dates": int(row["data_dates"]),
        "partitions": len(range_partitions),
        "rows": int(row["rows"]),
        "null_keys": int(row["null_keys"]),
        "duplicate_keys": int(row["duplicate_keys"]),
        "missing_open_partitions": sorted(expected_days - range_partitions),
        "extra_non_open_partitions": sorted(range_partitions - expected_days),
        "schema": schema,
    }


def _create_key_views(con: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    for name in ("daily_kline", *KEY_TABLES):
        pattern = data_dir / "stock" / name / "date=*" / "data.parquet"
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW {name}_keys AS
            SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code,
                   {_date_text('trade_date')} AS trade_date
            FROM read_parquet('{_sql_path(pattern)}', hive_partitioning=true, union_by_name=true)
            WHERE {_date_text('trade_date')} BETWEEN '{START}' AND '{END}'
            """
        )


def _key_diffs(con: duckdb.DuckDBPyConnection) -> dict[str, object]:
    result = {}
    for name in KEY_TABLES:
        overall = con.execute(
            f"SELECT count(*) FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)"
        ).fetchone()[0]
        overall_dates = con.execute(
            f"""SELECT count(DISTINCT d.trade_date), min(d.trade_date), max(d.trade_date)
                FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)"""
        ).fetchone()
        core = con.execute(
            f"""SELECT count(*) FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)
                WHERE regexp_matches(d.ts_code, '\\.(SH|SZ)$')"""
        ).fetchone()[0]
        suffix = con.execute(
            f"""SELECT regexp_extract(d.ts_code, '\\.[A-Z]+$', 0) AS suffix, count(*) AS rows
                FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)
                GROUP BY 1 ORDER BY 2 DESC"""
        ).fetchdf().to_dict("records")
        codes = con.execute(
            f"""SELECT d.ts_code, count(*) AS missing_days, min(d.trade_date) AS first_date, max(d.trade_date) AS last_date
                FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)
                GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 20"""
        ).fetchdf().to_dict("records")
        core_codes = con.execute(
            f"""SELECT d.ts_code, count(*) AS missing_days, min(d.trade_date) AS first_date, max(d.trade_date) AS last_date
                FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)
                WHERE regexp_matches(d.ts_code, '\\.(SH|SZ)$')
                GROUP BY 1 ORDER BY 2 DESC, 1"""
        ).fetchdf().to_dict("records")
        core_dates = con.execute(
            f"""SELECT count(DISTINCT d.trade_date), min(d.trade_date), max(d.trade_date)
                FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code, trade_date)
                WHERE regexp_matches(d.ts_code, '\\.(SH|SZ)$')"""
        ).fetchone()
        result[name] = {
            "missing_daily_keys": int(overall),
            "missing_dates": int(overall_dates[0]),
            "first_missing_date": overall_dates[1],
            "last_missing_date": overall_dates[2],
            "missing_core_sh_sz_keys": int(core),
            "core_missing_dates": int(core_dates[0]),
            "core_first_missing_date": core_dates[1],
            "core_last_missing_date": core_dates[2],
            "core_codes": core_codes,
            "by_suffix": suffix,
            "top_codes": codes,
        }
    return result


def _request_ledger(report_root: Path, expected_2009: set[str]) -> dict[str, object]:
    path = report_root / "request_ledger.jsonl"
    rows = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
    result = {}
    for name in TABLES:
        relevant = [row for row in rows if row.get("table") == name and row.get("trade_date") in expected_2009]
        success_dates = {row["trade_date"] for row in relevant if str(row.get("request_state", "")).startswith("success")}
        empty_dates = {row["trade_date"] for row in relevant if row.get("request_state") == "success_empty"}
        result[name] = {
            "successful_dates": len(success_dates),
            "empty_dates": len(empty_dates),
            "missing_success_dates": sorted(expected_2009 - success_dates),
            "failed_attempts_retained": sum(row.get("request_state") == "failed" for row in relevant),
        }
    return result


def _status_audit(config_path: Path) -> dict[str, object]:
    pro = pro_api(config_path)
    totals: Counter[str] = Counter()
    years = {}
    for year in range(2009, 2027):
        start = max(START, f"{year}0101")
        end = min(END, f"{year}1231")
        frame = pro.stock_status_daily(start_date=start, end_date=end)
        counts = {str(key): int(value) for key, value in frame["st_source"].value_counts(dropna=False).items()}
        totals.update(counts)
        core = frame[frame["ts_code"].astype(str).str.endswith((".SH", ".SZ"))]
        years[str(year)] = {
            "rows": len(frame),
            "sources": counts,
            "core_unknown": int(core["st_source"].eq("unknown").sum()),
        }
    return {
        "sources": dict(totals),
        "core_unknown": sum(value["core_unknown"] for value in years.values()),
        "years": years,
    }


def _universe_audit(data_dir: Path, expected_days: set[str]) -> dict[str, object]:
    root = data_dir / "stock" / "universe"
    result = {}
    for name_dir in sorted(root.glob("name=*")):
        name = name_dir.name.removeprefix("name=")
        dates = _partition_dates(name_dir)
        ranged = {date for date in dates if START <= date <= END}
        result[name] = {
            "first_date": min(ranged) if ranged else None,
            "last_date": max(ranged) if ranged else None,
            "partitions": len(ranged),
            "missing_open_dates": len(expected_days - ranged),
            "first_missing_dates": sorted(expected_days - ranged)[:20],
        }
    return result


def _industry_audit(con: duckdb.DuckDBPyConnection, data_dir: Path) -> dict[str, object]:
    source = data_dir / ".backfill_staging" / "tushare_daily_20090105_20161230" / "sw_member" / "data.parquet"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP VIEW sw_intervals AS
        SELECT DISTINCT CAST(ts_code AS VARCHAR) AS ts_code,
               replace(CAST(in_date AS VARCHAR), '-', '') AS in_date,
               CASE WHEN out_date IS NULL OR CAST(out_date AS VARCHAR) = '' THEN '99991231'
                    ELSE replace(CAST(out_date AS VARCHAR), '-', '') END AS out_date
        FROM read_parquet('{_sql_path(source)}')
        WHERE in_date IS NOT NULL
        """
    )
    raw = con.execute(
        """
        SELECT count(*) AS daily_keys,
               count(*) FILTER (WHERE EXISTS (
                   SELECT 1 FROM sw_intervals s WHERE s.ts_code=d.ts_code AND d.trade_date BETWEEN s.in_date AND s.out_date
               )) AS covered
        FROM daily_kline_keys d
        """
    ).fetchone()
    core = con.execute(
        """
        SELECT count(*) AS daily_keys,
               count(*) FILTER (WHERE EXISTS (
                   SELECT 1 FROM sw_intervals s WHERE s.ts_code=d.ts_code AND d.trade_date BETWEEN s.in_date AND s.out_date
               )) AS covered
        FROM daily_kline_keys d WHERE regexp_matches(d.ts_code, '\\.(SH|SZ)$')
        """
    ).fetchone()
    return {
        "source": "fresh Tushare staging; not published because local snapshot differs",
        "raw": {"daily_keys": int(raw[0]), "covered": int(raw[1]), "missing": int(raw[0] - raw[1])},
        "core_sh_sz": {"daily_keys": int(core[0]), "covered": int(core[1]), "missing": int(core[0] - core[1])},
    }


def _critical_dates(con: duckdb.DuckDBPyConnection) -> dict[str, object]:
    result = {}
    for date in KEY_DATES:
        result[date] = {}
        for name in ("daily_kline", *KEY_TABLES):
            result[date][name] = int(con.execute(f"SELECT count(*) FROM {name}_keys WHERE trade_date=?", [date]).fetchone()[0])
        result[date]["key_missing"] = {
            name: int(con.execute(
                f"SELECT count(*) FROM daily_kline_keys d ANTI JOIN {name}_keys x USING (ts_code,trade_date) WHERE d.trade_date=?",
                [date],
            ).fetchone()[0])
            for name in KEY_TABLES
        }
    return result


def main() -> None:
    config_path = ROOT / "config" / "settings.toml"
    cfg = load_config(config_path)
    calendar = read_trade_cal(cfg.data_dir, "SSE")
    cal_dates = calendar["cal_date"].astype(str).str.replace("-", "", regex=False)
    expected = set(cal_dates.loc[calendar["is_open"].astype(bool) & cal_dates.between(START, END)])
    expected_2009 = {date for date in expected if date.startswith("2009")}
    report_root = ROOT / "docs" / "superpowers" / "reports" / "tushare_daily_20090105_20161230"
    con = duckdb.connect()
    tables = {name: _table_summary(con, cfg.data_dir, name, expected) for name in TABLES}
    _create_key_views(con, cfg.data_dir)
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "range": {"start_date": START, "end_date": END, "sse_open_days": len(expected)},
        "tables": tables,
        "daily_key_diffs": _key_diffs(con),
        "request_ledger_2009": _request_ledger(report_root, expected_2009),
        "stock_status_daily": _status_audit(config_path),
        "universe": _universe_audit(cfg.data_dir, expected),
        "industry": _industry_audit(con, cfg.data_dir),
        "critical_dates": _critical_dates(con),
        "constraints": {
            "universe_backfill": "blocked: dirty zer0share/universe.py still reads official stock_st directly; not overwritten",
            "industry_publication": "blocked: fresh Tushare snapshot conflicts with local snapshot; no overwrite",
            "suspend_ledger": "new per-request ledger proves 2009 only; legacy 2010-2026 partitions have no equivalent request ledger",
        },
    }
    output = report_root / "availability_audit.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({
        "range": report["range"],
        "table_rows": {name: value["rows"] for name, value in tables.items()},
        "missing_partitions": {name: len(value["missing_open_partitions"]) for name, value in tables.items()},
        "key_diffs": report["daily_key_diffs"],
        "status_sources": report["stock_status_daily"]["sources"],
        "universe": report["universe"],
        "industry": report["industry"],
    }, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
