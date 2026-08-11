"""Controlled, one-time import of the external daily ST status snapshot.

The importer is intentionally separate from the normal sync pipeline.  It is
fail-closed, writes only the isolated stock_status_vendor directory, and never
overwrites an existing publication.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


GENERATOR_VERSION = "1.0.0"
APPROVED_SOURCE_SHA256 = "E5BCD614EAB71C00BAB0CE33275389A9ABC811F0F57E4DE8572E9E2C948CFFDC"
DEFAULT_REPOSITORY_ROOT = Path(r"C:\Users\hp\Documents\zer0share")
DEFAULT_ALLOWED_TARGET = DEFAULT_REPOSITORY_ROOT / "data" / "stock" / "stock_status_vendor"
EXPECTED_ROWS = 14_518_148
EXPECTED_DATES = 4_274
EXPECTED_CODES = 5_816
EXPECTED_IS_ST_TRUE = 458_538
EXPECTED_MIN_DATE = "20090105"
EXPECTED_MAX_DATE = "20260807"
OUTPUT_COLUMNS = ["trade_date", "ts_code", "is_st"]
SOURCE_COLUMNS = [
    "open", "high", "low", "close", "pre_close", "change", "pct_chg", "vol", "amount",
    "up_limit", "down_limit", "turnover_rate", "turnover_rate_f", "volume_ratio", "pe", "pe_ttm",
    "pb", "ps", "ps_ttm", "dv_ratio", "dv_ttm", "total_share", "float_share", "free_share",
    "total_mv", "circ_mv", "adj_factor", "suspend_timing", "suspend_type", "is_st", "listed_days",
    "trade_date", "ts_code",
]
SOURCE_TYPES = {
    **{name: "double" for name in SOURCE_COLUMNS[:27]},
    "suspend_timing": "large_string",
    "suspend_type": "large_string",
    "is_st": "int64",
    "listed_days": "double",
    "trade_date": "timestamp[ns]",
    "ts_code": "large_string",
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def _jsonable(value: Any) -> Any:
    if hasattr(value, "item"):
        return value.item()
    return value


def _assert_source_schema(source: Path) -> None:
    schema = pq.ParquetFile(source).schema_arrow
    if schema.names != SOURCE_COLUMNS:
        raise ValueError(f"source schema columns changed; expected {SOURCE_COLUMNS}, got {schema.names}")
    actual = {field.name: str(field.type) for field in schema}
    changed = {name: (SOURCE_TYPES[name], actual.get(name)) for name in SOURCE_COLUMNS if actual.get(name) != SOURCE_TYPES[name]}
    if changed:
        raise ValueError(f"source schema types changed: {changed}")


def _validate_source(source: Path) -> dict[str, Any]:
    if not source.is_file():
        raise FileNotFoundError(f"source parquet not found: {source}")
    source_sha256 = sha256_file(source)
    if source_sha256 != APPROVED_SOURCE_SHA256:
        raise ValueError(
            "source SHA-256 is not the approved snapshot: "
            f"expected {APPROVED_SOURCE_SHA256}, got {source_sha256}"
        )
    _assert_source_schema(source)
    with duckdb.connect() as connection:
        summary = connection.execute(
            """
            SELECT
                count(*) AS rows,
                count(DISTINCT trade_date) AS dates,
                count(DISTINCT ts_code) AS codes,
                count(DISTINCT (trade_date, ts_code)) AS unique_keys,
                count(*) FILTER (WHERE is_st = 1) AS is_st_true,
                count(*) FILTER (WHERE is_st IS NULL OR is_st NOT IN (0, 1)) AS invalid_is_st,
                count(*) FILTER (WHERE trade_date IS NULL OR ts_code IS NULL OR ts_code = '') AS invalid_keys,
                strftime(min(trade_date), '%Y%m%d') AS min_date,
                strftime(max(trade_date), '%Y%m%d') AS max_date
            FROM read_parquet(?)
            """,
            [str(source)],
        ).fetchone()
        partition_rows = connection.execute(
            """
            SELECT strftime(trade_date, '%Y') AS year, count(*) AS rows,
                   strftime(min(trade_date), '%Y%m%d') AS min_date,
                   strftime(max(trade_date), '%Y%m%d') AS max_date
            FROM read_parquet(?)
            GROUP BY 1 ORDER BY 1
            """,
            [str(source)],
        ).fetchall()
    names = [
        "rows", "dates", "codes", "unique_keys", "is_st_true", "invalid_is_st",
        "invalid_keys", "min_date", "max_date",
    ]
    stats = dict(zip(names, (_jsonable(item) for item in summary)))
    expected = {
        "rows": EXPECTED_ROWS,
        "dates": EXPECTED_DATES,
        "codes": EXPECTED_CODES,
        "unique_keys": EXPECTED_ROWS,
        "is_st_true": EXPECTED_IS_ST_TRUE,
        "invalid_is_st": 0,
        "invalid_keys": 0,
        "min_date": EXPECTED_MIN_DATE,
        "max_date": EXPECTED_MAX_DATE,
    }
    mismatches = {key: (expected[key], stats[key]) for key in expected if stats[key] != expected[key]}
    if mismatches:
        raise ValueError(f"source frozen validation failed: {mismatches}")
    return {
        "source_path": str(source.resolve()),
        "source_sha256": source_sha256,
        "source_schema": SOURCE_COLUMNS,
        "source_schema_types": SOURCE_TYPES,
        **stats,
        "partitions": [
            {"year": row[0], "rows": int(row[1]), "min_date": row[2], "max_date": row[3]}
            for row in partition_rows
        ],
    }


def _manifest(source_stats: dict[str, Any]) -> dict[str, Any]:
    manifest = {
        "manifest_version": 1,
        "generator_version": GENERATOR_VERSION,
        "source": source_stats,
        "extract_columns": OUTPUT_COLUMNS,
        "normalization": {
            "trade_date": "YYYYMMDD string",
            "ts_code": "source string, trimmed",
            "is_st": "boolean from integer 0/1",
        },
        "storage": {
            "path": "data/stock/stock_status_vendor",
            "partitioning": "year=YYYY/data.parquet",
            "schema": OUTPUT_COLUMNS,
            "compression": "zstd",
        },
        "semantic_limits": [
            "Covers only stock-date keys present in the source daily snapshot.",
            "Does not represent the complete official stock_st universe or all suspended ST stocks.",
            "Does not supply ST type, name, delisting, suspension, market, industry, or price facts.",
            "Must not be merged into or used as an alias for official stock_st.",
            "Normal runtime queries must not read the external source path.",
        ],
    }
    canonical = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    manifest["manifest_id"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest().upper()
    return manifest


def _assert_isolated_target(
    target: Path,
    *,
    repository_root: Path | None = None,
    allowed_target: Path | None = None,
) -> None:
    if (repository_root is None) != (allowed_target is None):
        raise ValueError("repository_root and allowed_target must be supplied together")
    if repository_root is None:
        expected = DEFAULT_ALLOWED_TARGET.resolve()
    else:
        root = repository_root.resolve()
        expected = (root / "data" / "stock" / "stock_status_vendor").resolve()
        if allowed_target.resolve() != expected:
            raise ValueError(f"refusing allowed target outside repository root: {allowed_target.resolve()}")
    resolved = target.resolve()
    if resolved != expected:
        raise ValueError(f"refusing target outside approved isolated path: {resolved}; expected {expected}")


def _manifest_core(manifest: dict[str, Any]) -> dict[str, Any]:
    core = json.loads(json.dumps(manifest, ensure_ascii=False, sort_keys=True))
    core.get("storage", {}).pop("partitions", None)
    return core


def _validate_published_target(target: Path, manifest: dict[str, Any]) -> None:
    manifest_path = target / "_manifest.json"
    if not manifest_path.is_file():
        raise FileExistsError(f"published target manifest missing: {manifest_path}")
    existing = json.loads(manifest_path.read_text(encoding="utf-8"))
    if existing.get("manifest_id") != manifest.get("manifest_id"):
        raise FileExistsError("target manifest differs; refusing reuse")
    if _manifest_core(existing) != _manifest_core(manifest):
        raise ValueError("target manifest content differs from the approved source manifest")

    expected = existing.get("storage", {}).get("partitions")
    if not isinstance(expected, list) or not expected:
        raise ValueError("target manifest has no complete partition inventory")
    expected_files = {str(item.get("file", "")).replace("\\", "/") for item in expected}
    if any(not name.startswith("year=") or not name.endswith("/data.parquet") for name in expected_files):
        raise ValueError("target manifest contains an invalid partition path")
    if len(expected_files) != len(expected):
        raise ValueError("target manifest contains duplicate partitions")

    year_dirs = {path.name for path in target.glob("year=*") if path.is_dir()}
    expected_year_dirs = {Path(name).parent.as_posix() for name in expected_files}
    if year_dirs != expected_year_dirs:
        raise ValueError(
            f"published partition directories differ: expected {sorted(expected_year_dirs)}, got {sorted(year_dirs)}"
        )
    actual_files = {
        path.relative_to(target).as_posix()
        for path in target.glob("year=*/*.parquet")
        if path.is_file()
    }
    if actual_files != expected_files:
        raise ValueError(
            f"published partition files differ: expected {sorted(expected_files)}, got {sorted(actual_files)}"
        )
    unexpected_root = [
        path.name for path in target.iterdir()
        if path.name != "_manifest.json" and not (path.is_dir() and path.name.startswith("year="))
    ]
    if unexpected_root:
        raise ValueError(f"published target contains unexpected entries: {unexpected_root}")
    for year_dir in (target / name for name in year_dirs):
        unexpected = [path.name for path in year_dir.iterdir() if path.name != "data.parquet"]
        if unexpected:
            raise ValueError(f"published partition contains unexpected entries: {year_dir} -> {unexpected}")

    expected_by_file = {str(item["file"]).replace("\\", "/"): item for item in expected}
    total_rows = 0
    total_min = None
    total_max = None
    for relative in sorted(expected_files):
        path = target / Path(relative)
        schema = pq.read_schema(path)
        if schema.names != OUTPUT_COLUMNS or [str(field.type) for field in schema] != ["string", "string", "bool"]:
            raise ValueError(f"published schema mismatch: {path} -> {schema}")
        with duckdb.connect() as connection:
            row = connection.execute(
                """
                SELECT count(*) AS rows,
                       min(trade_date) AS min_date,
                       max(trade_date) AS max_date,
                       count(DISTINCT (trade_date, ts_code)) AS unique_keys,
                       count(*) FILTER (WHERE is_st IS NULL) AS null_is_st
                FROM read_parquet(?)
                """,
                [str(path)],
            ).fetchone()
        item = expected_by_file[relative]
        observed = {
            "rows": int(row[0]),
            "min_date": None if row[1] is None else str(row[1]),
            "max_date": None if row[2] is None else str(row[2]),
            "unique_keys": int(row[3]),
            "null_is_st": int(row[4]),
        }
        if observed["rows"] != int(item.get("rows", -1)):
            raise ValueError(f"published row count mismatch: {path} -> {observed['rows']} != {item.get('rows')}")
        if observed["min_date"] != str(item.get("min_date")) or observed["max_date"] != str(item.get("max_date")):
            raise ValueError(f"published date range mismatch: {path} -> {observed}")
        if observed["unique_keys"] != observed["rows"] or observed["null_is_st"] != 0:
            raise ValueError(f"published key/boolean validation failed: {path} -> {observed}")
        actual_sha256 = sha256_file(path)
        if actual_sha256 != str(item.get("sha256", "")).upper():
            raise ValueError(f"published SHA-256 mismatch: {path}")
        total_rows += observed["rows"]
        total_min = observed["min_date"] if total_min is None else min(total_min, observed["min_date"])
        total_max = observed["max_date"] if total_max is None else max(total_max, observed["max_date"])

    source = existing.get("source", {})
    if total_rows != int(source.get("rows", -1)):
        raise ValueError(f"published total row count mismatch: {total_rows} != {source.get('rows')}")
    if total_min != str(source.get("min_date")) or total_max != str(source.get("max_date")):
        raise ValueError(f"published total date range mismatch: {total_min}, {total_max}")


def _write_staging(source: Path, staging: Path) -> None:
    sql = """
        COPY (
            SELECT
                strftime(trade_date, '%Y%m%d') AS trade_date,
                trim(CAST(ts_code AS VARCHAR)) AS ts_code,
                CAST(is_st AS BOOLEAN) AS is_st,
                strftime(trade_date, '%Y') AS year
            FROM read_parquet(?)
        ) TO ? (FORMAT PARQUET, PARTITION_BY (year), COMPRESSION ZSTD, FILENAME_PATTERN 'data.parquet')
    """
    with duckdb.connect() as connection:
        # DuckDB binds COPY's output parameter before the read_parquet parameter.
        connection.execute(sql, [str(staging), str(source)])


def _validate_staging(staging: Path, source_stats: dict[str, Any]) -> list[dict[str, Any]]:
    partitions: list[dict[str, Any]] = []
    with duckdb.connect() as connection:
        for year_dir in sorted(path for path in staging.glob("year=*") if path.is_dir()):
            files = sorted(year_dir.glob("*.parquet"))
            if len(files) != 1:
                raise ValueError(f"staging must contain exactly one parquet per year: {year_dir} -> {files}")
            partition = files[0]
            if partition.name != "data.parquet":
                target = partition.with_name("data.parquet")
                partition.rename(target)
                partition = target
            year = partition.parent.name.removeprefix("year=")
            schema = pq.read_schema(partition)
            if schema.names != OUTPUT_COLUMNS or [str(field.type) for field in schema] != ["string", "string", "bool"]:
                raise ValueError(f"staging schema mismatch: {partition} -> {schema}")
            row = connection.execute(
                """
                SELECT count(*) AS rows,
                       min(trade_date) AS min_date,
                       max(trade_date) AS max_date,
                       count(DISTINCT (trade_date, ts_code)) AS unique_keys,
                       count(*) FILTER (WHERE is_st IS NULL) AS null_is_st
                FROM read_parquet(?)
                """,
                [str(partition)],
            ).fetchone()
            if row[0] != row[3] or row[4] != 0:
                raise ValueError(f"staging key/boolean validation failed: {partition} -> {row}")
            partitions.append(
                {
                    "year": year,
                    "file": f"year={year}/data.parquet",
                    "rows": int(row[0]),
                    "min_date": row[1],
                    "max_date": row[2],
                    "sha256": sha256_file(partition),
                }
            )
    if sum(item["rows"] for item in partitions) != source_stats["rows"]:
        raise ValueError("staging row count does not match source")
    if [item["year"] for item in partitions] != [item["year"] for item in source_stats["partitions"]]:
        raise ValueError("staging partition list does not match source")
    return partitions


def import_vendor(
    source: Path,
    target: Path,
    dry_run: bool,
    *,
    repository_root: Path | None = None,
    allowed_target: Path | None = None,
) -> dict[str, Any]:
    _assert_isolated_target(target, repository_root=repository_root, allowed_target=allowed_target)
    source_stats = _validate_source(source)
    manifest = _manifest(source_stats)
    if dry_run:
        return {"mode": "dry-run", "writes": 0, "manifest": manifest}

    if target.exists():
        manifest_path = target / "_manifest.json"
        if not manifest_path.is_file():
            raise FileExistsError(f"target exists without manifest; refusing overwrite: {target}")
        existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        if existing.get("manifest_id") == manifest["manifest_id"]:
            _validate_published_target(target, manifest)
            return {"mode": "reuse", "writes": 0, "manifest_id": manifest["manifest_id"], "target": str(target)}
        raise FileExistsError("target manifest differs; refusing overwrite without explicit approval")

    stock_dir = target.parent
    staging = Path(tempfile.mkdtemp(prefix="stock_status_vendor.staging-", dir=str(stock_dir)))
    try:
        _write_staging(source, staging)
        partitions = _validate_staging(staging, source_stats)
        manifest["storage"]["partitions"] = partitions
        (staging / "_manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        _validate_published_target(staging, manifest)
        if target.exists():
            raise FileExistsError("target appeared during import; refusing publish")
        os.rename(staging, target)
        return {"mode": "publish", "writes": 1, "manifest_id": manifest["manifest_id"], "target": str(target)}
    except Exception:
        if staging.exists():
            shutil.rmtree(staging)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(r"D:\股票数据\stock_daily.parquet"))
    parser.add_argument(
        "--target",
        type=Path,
        default=Path(r"C:\Users\hp\Documents\zer0share\data\stock\stock_status_vendor"),
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    result = import_vendor(args.source, args.target, args.dry_run)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
