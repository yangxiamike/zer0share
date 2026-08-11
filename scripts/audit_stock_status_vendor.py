"""Build the internal coverage, conflict, and industry-gap audit artifacts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from zer0share.stock_status_coverage import load_stock_status_coverage
from zer0share.stock_status_integrity import verify_official_stock_st_integrity


DEFAULT_ROOT = Path(r"C:\Users\hp\Documents\zer0share")
START_DATE = "20090105"
END_DATE = "20260807"
AUDIT_DATES = ["20160809", "20160810", "20200701", "20260731"]
INDUSTRY_DATES = ["20100630", "20150630", "20200630", "20240628"]


def _files(root: Path, table: str, pattern: str) -> tuple[str, bool]:
    directory = root / "data" / "stock" / table
    return str(directory / pattern), any(directory.glob(pattern))


def build_audits(root: Path) -> dict[str, object]:
    coverage_ledger = load_stock_status_coverage(root / "data")
    daily_source, daily_exists = _files(root, "daily_kline", "date=*/data.parquet")
    official_source, official_exists = _files(root, "stock_st", "date=*/data.parquet")
    vendor_source, vendor_exists = _files(root, "stock_status_vendor", "year=*/data.parquet")
    if not daily_exists:
        raise FileNotFoundError("daily_kline data is required for the audit")
    if not vendor_exists:
        raise FileNotFoundError("stock_status_vendor data is required for the audit")
    daily_dates = [
        path.parent.name.removeprefix("date=")
        for path in sorted((root / "data" / "stock" / "daily_kline").glob("date=*/data.parquet"))
        if START_DATE <= path.parent.name.removeprefix("date=") <= END_DATE
    ]
    integrity = verify_official_stock_st_integrity(
        root / "data", coverage_ledger, daily_dates
    )
    official_read = (
        "SELECT substr(regexp_replace(CAST(trade_date AS VARCHAR), '[^0-9]', '', 'g'), 1, 8) AS trade_date, "
        "ts_code, TRUE AS official_is_st FROM read_parquet(?, hive_partitioning=true, union_by_name=true) "
        "GROUP BY 1, 2"
        if official_exists else
        "SELECT CAST(NULL AS VARCHAR) AS trade_date, CAST(NULL AS VARCHAR) AS ts_code, "
        "CAST(NULL AS BOOLEAN) AS official_is_st WHERE FALSE"
    )
    rules = coverage_ledger["rules"]
    holes = coverage_ledger["official_hole_days"]
    ledger_start = rules["official_proven_start"]
    ledger_end = rules["official_proven_end"]
    official_coverage = (
        "SELECT strftime(day, '%Y%m%d') AS trade_date "
        "FROM generate_series(CAST(? AS DATE), CAST(? AS DATE), INTERVAL 1 DAY) AS series(day) "
        f"WHERE strftime(day, '%Y%m%d') NOT IN ({', '.join('?' for _ in holes)})"
    )
    official_coverage_params = [
        f"{ledger_start[:4]}-{ledger_start[4:6]}-{ledger_start[6:]}",
        f"{ledger_end[:4]}-{ledger_end[4:6]}-{ledger_end[6:]}",
        *holes,
    ]
    with duckdb.connect() as connection:
        coverage = connection.execute(
            f"""
            WITH daily AS (
                SELECT substr(regexp_replace(CAST(trade_date AS VARCHAR), '[^0-9]', '', 'g'), 1, 8) AS trade_date,
                       ts_code
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
                WHERE trade_date >= ? AND trade_date <= ?
                GROUP BY 1, 2
            ),
            official_rows AS ({official_read}),
            official_coverage AS ({official_coverage}),
            vendor_rows AS (
                SELECT CAST(trade_date AS VARCHAR) AS trade_date, ts_code, CAST(is_st AS BOOLEAN) AS vendor_is_st
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
                GROUP BY 1, 2, 3
            )
            SELECT d.trade_date,
                   count(*) AS daily_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NOT NULL) AS official_covered_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NULL AND v.ts_code IS NOT NULL) AS vendor_fallback_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NULL AND v.ts_code IS NULL) AS unknown_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NOT NULL AND v.ts_code IS NOT NULL) AS overlap_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NOT NULL AND v.ts_code IS NOT NULL
                                      AND COALESCE(o.official_is_st, FALSE) IS DISTINCT FROM v.vendor_is_st) AS conflict_rows,
                   count(*) FILTER (WHERE oc.trade_date IS NOT NULL AND o.ts_code IS NOT NULL) AS official_st_rows,
                   count(*) FILTER (WHERE v.vendor_is_st) AS vendor_st_rows
            FROM daily d
            LEFT JOIN official_rows o USING (trade_date, ts_code)
            LEFT JOIN official_coverage oc USING (trade_date)
            LEFT JOIN vendor_rows v USING (trade_date, ts_code)
            GROUP BY 1 ORDER BY 1
            """,
            [daily_source, START_DATE, END_DATE, *([official_source] if official_exists else []), *official_coverage_params, vendor_source],
        ).fetchdf()
        conflicts = connection.execute(
            f"""
            WITH daily AS (
                SELECT substr(regexp_replace(CAST(trade_date AS VARCHAR), '[^0-9]', '', 'g'), 1, 8) AS trade_date,
                       ts_code
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
                WHERE trade_date >= ? AND trade_date <= ?
                GROUP BY 1, 2
            ),
            official_rows AS ({official_read}),
            official_coverage AS ({official_coverage}),
            vendor_rows AS (
                SELECT CAST(trade_date AS VARCHAR) AS trade_date, ts_code, CAST(is_st AS BOOLEAN) AS vendor_is_st
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
                GROUP BY 1, 2, 3
            )
            SELECT d.trade_date, d.ts_code,
                   COALESCE(o.official_is_st, FALSE) AS official_is_st,
                   v.vendor_is_st,
                   'zer0share_stock_st' AS resolution
            FROM daily d
            JOIN official_coverage oc USING (trade_date)
            LEFT JOIN official_rows o USING (trade_date, ts_code)
            JOIN vendor_rows v USING (trade_date, ts_code)
            WHERE COALESCE(o.official_is_st, FALSE) IS DISTINCT FROM v.vendor_is_st
            ORDER BY d.trade_date, d.ts_code
            """,
            [daily_source, START_DATE, END_DATE, *([official_source] if official_exists else []), *official_coverage_params, vendor_source],
        ).fetchdf()
        if official_exists:
            official_table_stats = connection.execute(
                """
                SELECT substr(regexp_replace(CAST(trade_date AS VARCHAR), '[^0-9]', '', 'g'), 1, 8) AS trade_date,
                       count(*) AS official_table_st_rows
                FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
                GROUP BY 1
                """,
                [official_source],
            ).fetchdf()
            coverage = coverage.merge(official_table_stats, on="trade_date", how="left")
        else:
            coverage["official_table_st_rows"] = 0
        coverage["official_table_st_rows"] = coverage["official_table_st_rows"].fillna(0).astype(int)
        special = coverage[coverage["trade_date"].isin(AUDIT_DATES)].copy()

        industry_source = str(root / "data" / "stock" / "industry" / "sw_member" / "data.parquet")
        industry_rows = []
        for audit_date in INDUSTRY_DATES:
            row = connection.execute(
                """
                WITH keys AS (
                    SELECT DISTINCT d.ts_code
                    FROM read_parquet(?, hive_partitioning=true, union_by_name=true) d
                    WHERE CAST(d.trade_date AS VARCHAR) = ?
                ),
                eligible_keys AS (
                    SELECT ts_code FROM keys WHERE RIGHT(ts_code, 3) IN ('.SH', '.SZ')
                ),
                members AS (
                    SELECT DISTINCT ts_code
                    FROM read_parquet(?)
                    WHERE CAST(in_date AS VARCHAR) <= ?
                      AND (out_date IS NULL OR CAST(out_date AS VARCHAR) = '' OR ? < CAST(out_date AS VARCHAR))
                )
                SELECT (SELECT count(*) FROM keys) AS daily_codes,
                       (SELECT count(*) FROM keys k JOIN members m USING (ts_code)) AS known_codes
                       ,(SELECT count(*) FROM eligible_keys) AS eligible_codes,
                       (SELECT count(*) FROM eligible_keys k JOIN members m USING (ts_code)) AS eligible_known_codes
                """,
                [daily_source, audit_date, industry_source, audit_date, audit_date],
            ).fetchone()
            missing_codes = connection.execute(
                """
                WITH keys AS (
                    SELECT DISTINCT d.ts_code
                    FROM read_parquet(?, hive_partitioning=true, union_by_name=true) d
                    WHERE CAST(d.trade_date AS VARCHAR) = ?
                ),
                members AS (
                    SELECT DISTINCT ts_code
                    FROM read_parquet(?)
                    WHERE CAST(in_date AS VARCHAR) <= ?
                      AND (out_date IS NULL OR CAST(out_date AS VARCHAR) = '' OR ? < CAST(out_date AS VARCHAR))
                )
                SELECT list(k.ts_code ORDER BY k.ts_code)
                FROM keys k LEFT JOIN members m USING (ts_code)
                WHERE m.ts_code IS NULL
                """,
                [daily_source, audit_date, industry_source, audit_date, audit_date],
            ).fetchone()[0]
            missing = [] if missing_codes is None else [str(item) for item in missing_codes]
            industry_rows.append(
                {
                    "trade_date": audit_date,
                    "daily_codes": int(row[0]),
                    "known_codes": int(row[1]),
                    "missing_codes": len(missing),
                    "coverage_rate": round(float(row[1]) / float(row[0]), 8) if row[0] else None,
                    "excluded_920_bj_codes": int(row[0] - row[2]),
                    "research_eligible_sh_sz_codes": int(row[2]),
                    "research_eligible_known_codes": int(row[3]),
                    "research_eligible_missing_codes": int(row[2] - row[3]),
                    "research_eligible_coverage_rate": round(float(row[3]) / float(row[2]), 8) if row[2] else None,
                    "missing_ts_codes": missing,
                    "source": "zer0share stock/industry/sw_member only",
                    "out_date_inclusive": False,
                }
            )

    report_dir = root / "docs" / "superpowers" / "reports" / "stock_status_vendor"
    report_dir.mkdir(parents=True, exist_ok=True)
    coverage_payload = {
        "source": "zer0share internal daily_kline + stock_st + stock_status_vendor",
        "range": {"start_date": START_DATE, "end_date": END_DATE},
        "coverage_ledger": {
            "path": "data/stock/stock_status_coverage.json",
            "official_proven_start": rules["official_proven_start"],
            "official_proven_end": rules["official_proven_end"],
            "official_hole_days": len(holes),
            "source_report_sha256": coverage_ledger["source"]["report_sha256"],
            "semantics": "Runtime coverage is ledger-driven; no non-empty official-date heuristic.",
        },
        "official_integrity": {
            "path": "data/stock/stock_status_official_integrity.json",
            "manifest_id": integrity["manifest_id"],
            "verified_dates": integrity["verified_dates"],
            "semantics": "Physical integrity validates only ledger-proven requested dates and never proves coverage.",
        },
        "selection": {
            "official_covered": "coverage-ledger date from 20160809 through 20260807, excluding the 25 audited hole days",
            "official_gap_fallback": "vendor row on a coverage-ledger hole or pre-20160809 unproven date",
            "unknown": "daily stock-date key outside ledger-proven coverage with neither vendor row nor official fallback",
            "conflict_resolution": "official stock_st wins and is separately audited",
        },
        "summary": {
            "dates": int(len(coverage)),
            "daily_rows": int(coverage["daily_rows"].sum()),
            "official_covered_rows": int(coverage["official_covered_rows"].sum()),
            "vendor_fallback_rows": int(coverage["vendor_fallback_rows"].sum()),
            "unknown_rows": int(coverage["unknown_rows"].sum()),
            "overlap_rows": int(coverage["overlap_rows"].sum()),
            "conflict_rows": int(coverage["conflict_rows"].sum()),
        },
        "audit_dates": special.to_dict("records"),
        "daily": coverage.to_dict("records"),
    }
    (report_dir / "coverage.json").write_text(
        json.dumps(coverage_payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
    )
    pq.write_table(pa.Table.from_pandas(conflicts, preserve_index=False), report_dir / "conflicts.parquet")
    industry_payload = {
        "industry_system": "申万一级行业",
        "fallback_sources": [],
        "historical_backfill": False,
        "source_repull_can_fill_early_gaps": False,
        "audits": industry_rows,
    }
    (report_dir / "industry_coverage.json").write_text(
        json.dumps(industry_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    acceptance = f"""# stock_status_vendor 验收记录

## 数据与隔离

- 运行范围：`{START_DATE}` 至 `{END_DATE}`，基础键来自 zer0share `daily_kline`。
- vendor 仅保留 `trade_date, ts_code, is_st`，官方 `stock_st` 未被写入、别名或合并。

## 覆盖裁决与物理完整性

- 覆盖裁决只读取 `data/stock/stock_status_coverage.json`，禁止用“非空官方日”启发式推断。
- 2016-08-09 至 2026-08-07（排除台账列明的 25 个空洞日）为官方已证明覆盖；2016-08-08 以前和 25 个空洞日均为未证明。
- 未证明日期有 vendor 行才 fallback，否则保持 `unknown`；不得解释为 `False`。
- 独立的 `data/stock/stock_status_official_integrity.json` 只验证台账已证明且本次审计涉及的官方物理分区，不承担覆盖证明。
- 本次核对 {integrity['verified_dates']} 个官方分区；缺分区、缺证据、schema/行数/SHA-256 漂移均 fail-closed，禁止静默转为 `False` 或 vendor fallback。
- 重叠冲突逐行写入 `conflicts.parquet`，由官方裁决。

## 结果摘要

```json
{json.dumps(coverage_payload['summary'], ensure_ascii=False, indent=2)}
```

特殊对账见 `coverage.json`；申万历史缺口见 `industry_coverage.json`。不引入其他行业源，不做未来分类回填。
"""
    (report_dir / "acceptance.md").write_text(acceptance, encoding="utf-8")
    return {
        "coverage": str(report_dir / "coverage.json"),
        "conflicts": str(report_dir / "conflicts.parquet"),
        "industry": str(report_dir / "industry_coverage.json"),
        "acceptance": str(report_dir / "acceptance.md"),
        "summary": coverage_payload["summary"],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    args = parser.parse_args()
    print(json.dumps(build_audits(args.root), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
