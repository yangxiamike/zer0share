"""Generate machine-readable evidence for the SH/SZ daily research certification."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq


UNIVERSES = (
    "univ_research_base",
    "univ_trade_base",
    "univ_trade_hs300",
    "univ_trade_mainboard",
    "univ_trade_zz500",
    "univ_trade_zz1000",
)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest().upper()


def raw_manifest(root: Path) -> dict[str, object]:
    table = root / "stock" / "stk_limit"
    records = []
    aggregate = hashlib.sha256()
    for path in sorted(table.glob("date=*/data.parquet")):
        relative = path.relative_to(table).as_posix()
        size = path.stat().st_size
        rows = pq.ParquetFile(path).metadata.num_rows
        digest = sha256_file(path)
        aggregate.update(f"{relative}\0{size}\0{digest}\n".encode("utf-8"))
        records.append({"path": relative, "size_bytes": size, "rows": rows, "sha256": digest})
    return {
        "algorithm": "SHA256(sorted(relative_path\\0size\\0file_sha256\\n))",
        "files": len(records),
        "total_bytes": sum(item["size_bytes"] for item in records),
        "total_rows": sum(item["rows"] for item in records),
        "aggregate_sha256": aggregate.hexdigest().upper(),
        "partitions": records,
    }


def query_resolution(root: Path, start: str, end: str) -> dict[str, object]:
    daily = (root / "stock" / "daily_kline" / "date=*" / "data.parquet").as_posix()
    limits = (root / "stock" / "stk_limit" / "date=*" / "data.parquet").as_posix()
    con = duckdb.connect()
    canonical = "CASE WHEN ts_code='000043.SZ' AND CAST(trade_date AS VARCHAR)<='20191213' THEN '001914.SZ' ELSE ts_code END"
    date_expr = "replace(CAST(trade_date AS VARCHAR), '-', '')"
    scope = f"{date_expr} BETWEEN '{start}' AND '{end}'"
    resolution_sql = f"""
        WITH daily_raw AS (
          SELECT {date_expr} AS trade_date, ts_code
          FROM read_parquet(?, union_by_name=true)
          WHERE {scope} AND (ts_code LIKE '%.SH' OR ts_code LIKE '%.SZ')
        ), daily_keys AS (
          SELECT DISTINCT trade_date, {canonical} AS ts_code FROM daily_raw
        ), limit_raw AS (
          SELECT {date_expr} AS trade_date, ts_code
          FROM read_parquet(?, union_by_name=true)
          WHERE {scope} AND (ts_code LIKE '%.SH' OR ts_code LIKE '%.SZ')
        ), limit_keys AS (
          SELECT trade_date, {canonical} AS ts_code, count(*) AS candidates
          FROM limit_raw GROUP BY 1, 2
        )
        SELECT d.trade_date, d.ts_code
        FROM daily_keys d LEFT JOIN limit_keys l USING (trade_date, ts_code)
        WHERE l.ts_code IS NULL ORDER BY 1, 2
    """
    missing = con.execute(resolution_sql, [daily, limits]).fetchdf()
    recovered = con.execute(
        f"""
        WITH d AS (
          SELECT DISTINCT {date_expr} trade_date
          FROM read_parquet(?, union_by_name=true)
          WHERE ts_code='001914.SZ' AND {scope}
        ), l AS (
          SELECT DISTINCT {date_expr} trade_date
          FROM read_parquet(?, union_by_name=true)
          WHERE ts_code='000043.SZ' AND {date_expr}<='20191213' AND {scope}
        ), raw_new AS (
          SELECT DISTINCT {date_expr} trade_date
          FROM read_parquet(?, union_by_name=true)
          WHERE ts_code='001914.SZ' AND {scope}
        )
        SELECT count(*) FROM d JOIN l USING (trade_date)
        LEFT JOIN raw_new n USING (trade_date) WHERE n.trade_date IS NULL
        """,
        [daily, limits, limits],
    ).fetchone()[0]
    boundary = con.execute(
        f"""SELECT ts_code, min({date_expr}), max({date_expr}), count(*)
        FROM read_parquet(?, union_by_name=true)
        WHERE ts_code IN ('000043.SZ','001914.SZ') AND {scope}
        GROUP BY ts_code ORDER BY ts_code""",
        [limits],
    ).fetchall()
    conflicts = con.execute(
        f"""WITH r AS (
        SELECT {date_expr} trade_date, {canonical} ts_code
        FROM read_parquet(?, union_by_name=true) WHERE {scope})
        SELECT count(*) FROM (SELECT trade_date, ts_code FROM r GROUP BY 1,2 HAVING count(*)>1)""",
        [limits],
    ).fetchone()[0]
    return {
        "canonical_ts_code": "001914.SZ",
        "historical_source_ts_code": "000043.SZ",
        "historical_effective_through": "20191213",
        "canonical_effective_from": "20191216",
        "recovered_daily_stock_dates": int(recovered),
        "source_boundaries": [
            {"source_ts_code": row[0], "first": row[1], "last": row[2], "rows": row[3]}
            for row in boundary
        ],
        "canonical_conflicts": int(conflicts),
        "remaining_sh_sz_missing": missing.to_dict("records"),
    }


def sse_open_dates(root: Path, start: str, end: str) -> set[str]:
    table = pq.ParquetFile(
        root / "stock" / "trade_cal" / "exchange=SSE" / "data.parquet"
    ).read(columns=["cal_date", "is_open"])
    values = table.to_pydict()
    return {
        str(day).replace("-", "")
        for day, is_open in zip(values["cal_date"], values["is_open"])
        if is_open and start <= str(day).replace("-", "") <= end
    }


def universe_coverage(
    root: Path, start: str, end: str, expected_dates: set[str]
) -> dict[str, object]:
    result = {}
    for name in UNIVERSES:
        directory = root / "stock" / "universe" / f"name={name}"
        dates = sorted(
            path.parent.name.removeprefix("date=")
            for path in directory.glob("date=*/data.parquet")
            if start <= path.parent.name.removeprefix("date=") <= end
        )
        duplicate_keys = 0
        rows = 0
        empty_dates = []
        nonempty_dates = []
        for path in directory.glob("date=*/data.parquet"):
            day = path.parent.name.removeprefix("date=")
            if not start <= day <= end:
                continue
            table = pq.read_table(path, columns=["trade_date", "universe", "ts_code"]).to_pandas()
            rows += len(table)
            if table.empty:
                empty_dates.append(day)
            else:
                nonempty_dates.append(day)
            duplicate_keys += int(table.duplicated(["trade_date", "universe", "ts_code"]).sum())
        result[name] = {
            "partitions": len(dates),
            "first": dates[0] if dates else None,
            "last": dates[-1] if dates else None,
            "rows": rows,
            "empty_partitions": len(empty_dates),
            "empty_date_samples": (
                empty_dates if len(empty_dates) <= 100
                else [*empty_dates[:20], "...", *empty_dates[-20:]]
            ),
            "first_nonempty": min(nonempty_dates) if nonempty_dates else None,
            "duplicate_keys": duplicate_keys,
            "missing_calendar_dates": sorted(expected_dates - set(dates)),
            "extra_calendar_dates": sorted(set(dates) - expected_dates),
        }
    return result


def existing_universe_manifest(root: Path, start: str = "20130104") -> dict[str, object]:
    aggregate = hashlib.sha256()
    files = 0
    total_bytes = 0
    for name in UNIVERSES:
        directory = root / "stock" / "universe" / f"name={name}"
        for path in sorted(directory.glob("date=*/data.parquet")):
            day = path.parent.name.removeprefix("date=")
            if day < start:
                continue
            relative = path.relative_to(root).as_posix()
            size = path.stat().st_size
            digest = sha256_file(path)
            aggregate.update(f"{relative}\0{size}\0{digest}\n".encode("utf-8"))
            files += 1
            total_bytes += size
    return {
        "scope_start": start,
        "files": files,
        "total_bytes": total_bytes,
        "aggregate_sha256": aggregate.hexdigest().upper(),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--start-date", default="20090105")
    parser.add_argument("--end-date", default="20260807")
    parser.add_argument("--raw-baseline", type=Path)
    parser.add_argument("--raw-baseline-output", type=Path)
    parser.add_argument("--universe-baseline", type=Path)
    parser.add_argument("--universe-baseline-output", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--enforce-certification", action="store_true")
    args = parser.parse_args()
    if args.enforce_certification and (
        args.raw_baseline is None or args.universe_baseline is None
    ):
        parser.error(
            "--enforce-certification requires --raw-baseline and --universe-baseline"
        )
    current_raw = raw_manifest(args.data_dir)
    if args.raw_baseline_output:
        args.raw_baseline_output.parent.mkdir(parents=True, exist_ok=True)
        args.raw_baseline_output.write_text(
            json.dumps(current_raw, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    current_existing_universe = existing_universe_manifest(args.data_dir)
    if args.universe_baseline_output:
        args.universe_baseline_output.parent.mkdir(parents=True, exist_ok=True)
        args.universe_baseline_output.write_text(
            json.dumps(current_existing_universe, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    baseline = None
    if args.raw_baseline:
        baseline = json.loads(args.raw_baseline.read_text(encoding="utf-8"))
    universe_baseline = None
    if args.universe_baseline:
        universe_baseline = json.loads(args.universe_baseline.read_text(encoding="utf-8"))
    resolution = query_resolution(args.data_dir, args.start_date, args.end_date)
    expected_dates = sse_open_dates(args.data_dir, args.start_date, args.end_date)
    universes = universe_coverage(
        args.data_dir, args.start_date, args.end_date, expected_dates
    )
    expected_missing = [
        {"trade_date": "20181219", "ts_code": "000022.SZ"},
        {"trade_date": "20181220", "ts_code": "000022.SZ"},
        {"trade_date": "20190722", "ts_code": "688033.SH"},
    ]
    expected_empty_research_dates = [
        "20090105", "20090106", "20090107", "20090108", "20090109",
        "20090112", "20090113", "20090114", "20090115", "20090116",
        "20090119", "20090120", "20090121", "20090122", "20090123",
        "20090202", "20090203", "20090204", "20090205",
        "20130104", "20130107", "20130108", "20130109", "20130110",
        "20130111", "20130114", "20130115", "20130116", "20130117",
        "20130118", "20130121", "20130122", "20130123", "20130124",
        "20130125", "20130128", "20130129", "20130130",
    ]
    checks = {
        "raw_baseline_matches": baseline is None or current_raw == baseline,
        "universe_2013_plus_baseline_matches": universe_baseline is None or current_existing_universe == universe_baseline,
        "recovered_001914_stock_dates": resolution["recovered_daily_stock_dates"] == 2543,
        "canonical_conflicts_zero": resolution["canonical_conflicts"] == 0,
        "remaining_gap_keys_exact": resolution["remaining_sh_sz_missing"] == expected_missing,
        "six_universes_match_sse_calendar_without_duplicate_keys": all(
            len(expected_dates) == 4274
            and item["partitions"] == 4274
            and item["duplicate_keys"] == 0
            and item["missing_calendar_dates"] == []
            and item["extra_calendar_dates"] == []
            for item in universes.values()
        ),
        "research_base_empty_dates_exact_and_registered": (
            universes["univ_research_base"]["empty_partitions"] == 38
            and universes["univ_research_base"]["empty_date_samples"]
            == expected_empty_research_dates
        ),
    }
    payload = {
        "audit_version": 1,
        "scope": {"market": "SH/SZ", "start": args.start_date, "end": args.end_date, "bj_default_excluded": True},
        "raw_stk_limit": {
            "current": current_raw,
            "baseline_matches": checks["raw_baseline_matches"],
            "baseline_path": str(args.raw_baseline) if args.raw_baseline else None,
        },
        "code_resolution": resolution,
        "existing_universe_2013_plus": {
            "current": current_existing_universe,
            "baseline_matches": checks["universe_2013_plus_baseline_matches"],
            "baseline_path": str(args.universe_baseline) if args.universe_baseline else None,
        },
        "universe": universes,
        "certification_checks": checks,
        "certification_passed": all(checks.values()),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    if args.enforce_certification and not payload["certification_passed"]:
        failed = [name for name, passed in checks.items() if not passed]
        raise SystemExit(f"certification gates failed: {', '.join(failed)}")


if __name__ == "__main__":
    main()
