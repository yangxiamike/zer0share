"""Frozen physical-integrity evidence for ledger-covered official stock_st days."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable
from pathlib import Path

import pyarrow.parquet as pq

from zer0share.stock_status_coverage import (
    LEDGER_RELATIVE_PATH,
    is_official_covered,
    load_stock_status_coverage,
)


INTEGRITY_RELATIVE_PATH = Path("stock") / "stock_status_official_integrity.json"
INTEGRITY_VERSION = 1
PRODUCTION_DATA_DIR = Path(r"C:\Users\hp\Documents\zer0share\data")
APPROVED_PRODUCTION_MANIFEST_ID = "CD403AE85D040C808F9694024BD3720532EEB4B21C067327845C935A138EB0DA"
REQUIRED_OFFICIAL_COLUMNS = {"trade_date", "ts_code"}
ALGORITHM = {
    "partition_path": "stock/stock_st/date=YYYYMMDD/data.parquet",
    "row_count": "Parquet metadata num_rows",
    "content_digest": "SHA-256 of exact data.parquet bytes",
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest().upper()


def _canonical_digest(value: object) -> str:
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest().upper()


def _coverage_binding(data_dir: Path, ledger: dict[str, object]) -> dict[str, object]:
    rules = ledger["rules"]
    return {
        "coverage_ledger_path": str(LEDGER_RELATIVE_PATH).replace("\\", "/"),
        "coverage_ledger_sha256": sha256_file(data_dir / LEDGER_RELATIVE_PATH),
        "official_proven_start": rules["official_proven_start"],
        "official_proven_end": rules["official_proven_end"],
        "hole_days_sha256": _canonical_digest(ledger["official_hole_days"]),
        "source_report_sha256": ledger["source"]["report_sha256"].upper(),
        "reconstruction_script_sha256": ledger["source"]["reconstruction_script_sha256"].upper(),
    }


def _partition_record(path: Path, trade_date: str) -> dict[str, object]:
    try:
        parquet = pq.ParquetFile(path)
    except (OSError, ValueError) as exc:
        raise ValueError(f"official stock_st integrity unreadable partition: {path}") from exc
    columns = set(parquet.schema_arrow.names)
    if not REQUIRED_OFFICIAL_COLUMNS.issubset(columns):
        raise ValueError(f"official stock_st integrity schema mismatch: {path}")
    return {
        "trade_date": trade_date,
        "rows": int(parquet.metadata.num_rows),
        "sha256": sha256_file(path),
    }


def build_stock_status_official_integrity(data_dir: Path) -> dict[str, object]:
    """Build evidence in memory without modifying official stock_st data."""
    data_dir = Path(data_dir)
    ledger = load_stock_status_coverage(data_dir)
    daily_root = data_dir / "stock" / "daily_kline"
    records: list[dict[str, object]] = []
    for daily_path in sorted(daily_root.glob("date=*/data.parquet")):
        trade_date = daily_path.parent.name.removeprefix("date=")
        if not is_official_covered(ledger, trade_date):
            continue
        official_path = data_dir / "stock" / "stock_st" / f"date={trade_date}" / "data.parquet"
        if not official_path.is_file():
            raise ValueError(
                f"official stock_st integrity missing partition for ledger-covered daily date: {trade_date}"
            )
        records.append(_partition_record(official_path, trade_date))
    body: dict[str, object] = {
        "manifest_version": INTEGRITY_VERSION,
        "coverage_binding": _coverage_binding(data_dir, ledger),
        "algorithm": ALGORITHM,
        "partition_count": len(records),
        "partitions": records,
        "semantics": (
            "Physical integrity only: validates stock_st partitions on dates already proven by the "
            "coverage ledger; it never proves coverage or enables vendor fallback."
        ),
    }
    return {"manifest_id": _canonical_digest(body), **body}


def write_stock_status_official_integrity(data_dir: Path) -> Path:
    """Build, stage beside the destination, re-read, then atomically publish evidence."""
    data_dir = Path(data_dir)
    manifest = build_stock_status_official_integrity(data_dir)
    if (
        data_dir.resolve() == PRODUCTION_DATA_DIR.resolve()
        and manifest["manifest_id"] != APPROVED_PRODUCTION_MANIFEST_ID
    ):
        raise ValueError("official stock_st integrity production manifest is not approved")
    target = data_dir / INTEGRITY_RELATIVE_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.with_name(f"{target.name}.staging-{os.getpid()}")
    staging.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    try:
        json.loads(staging.read_text(encoding="utf-8"))
        staging.replace(target)
    finally:
        if staging.exists():
            staging.unlink()
    return target


def load_stock_status_official_integrity(
    data_dir: Path,
    ledger: dict[str, object] | None = None,
) -> dict[str, object]:
    data_dir = Path(data_dir)
    ledger = ledger or load_stock_status_coverage(data_dir)
    path = data_dir / INTEGRITY_RELATIVE_PATH
    if not path.is_file():
        raise FileNotFoundError(f"official stock_st integrity manifest missing: {path}")
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"official stock_st integrity manifest unreadable: {path}") from exc
    if not isinstance(manifest, dict) or manifest.get("manifest_version") != INTEGRITY_VERSION:
        raise ValueError("official stock_st integrity manifest version is unsupported")
    required = {"manifest_id", "coverage_binding", "algorithm", "partition_count", "partitions", "semantics"}
    if required - set(manifest):
        raise ValueError("official stock_st integrity manifest is incomplete")
    body = {key: value for key, value in manifest.items() if key != "manifest_id"}
    if manifest["manifest_id"] != _canonical_digest(body):
        raise ValueError("official stock_st integrity manifest digest mismatch")
    if (
        data_dir.resolve() == PRODUCTION_DATA_DIR.resolve()
        and manifest["manifest_id"] != APPROVED_PRODUCTION_MANIFEST_ID
    ):
        raise ValueError("official stock_st integrity production manifest identity drifted")
    if manifest["coverage_binding"] != _coverage_binding(data_dir, ledger):
        raise ValueError("official stock_st integrity coverage binding drifted")
    if manifest["algorithm"] != ALGORITHM:
        raise ValueError("official stock_st integrity algorithm drifted")
    records = manifest["partitions"]
    if not isinstance(records, list) or manifest["partition_count"] != len(records):
        raise ValueError("official stock_st integrity partition inventory is invalid")
    dates: list[str] = []
    for record in records:
        if not isinstance(record, dict) or set(record) != {"trade_date", "rows", "sha256"}:
            raise ValueError("official stock_st integrity partition record is invalid")
        trade_date = record["trade_date"]
        digest = record["sha256"]
        if (
            not isinstance(trade_date, str)
            or len(trade_date) != 8
            or not trade_date.isdigit()
            or not is_official_covered(ledger, trade_date)
            or not isinstance(record["rows"], int)
            or record["rows"] < 0
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(char not in "0123456789ABCDEF" for char in digest)
        ):
            raise ValueError("official stock_st integrity partition record is invalid")
        dates.append(trade_date)
    if dates != sorted(set(dates)):
        raise ValueError("official stock_st integrity partition dates are not sorted and unique")
    return manifest


def verify_official_stock_st_integrity(
    data_dir: Path,
    ledger: dict[str, object],
    daily_dates: Iterable[str],
) -> dict[str, object]:
    """Verify only requested ledger-covered dates; never infer coverage from files."""
    required_dates = sorted({day for day in daily_dates if is_official_covered(ledger, day)})
    if not required_dates:
        return {"verified_dates": 0, "manifest_id": None}
    manifest = load_stock_status_official_integrity(data_dir, ledger)
    inventory = {record["trade_date"]: record for record in manifest["partitions"]}
    for trade_date in required_dates:
        expected = inventory.get(trade_date)
        if expected is None:
            raise ValueError(f"official stock_st integrity evidence missing for covered date: {trade_date}")
        path = Path(data_dir) / "stock" / "stock_st" / f"date={trade_date}" / "data.parquet"
        if not path.is_file():
            raise ValueError(f"official stock_st integrity missing partition for covered date: {trade_date}")
        actual = _partition_record(path, trade_date)
        if actual["rows"] != expected["rows"]:
            raise ValueError(f"official stock_st integrity row-count mismatch for covered date: {trade_date}")
        if actual["sha256"] != expected["sha256"]:
            raise ValueError(f"official stock_st integrity SHA-256 mismatch for covered date: {trade_date}")
    return {"verified_dates": len(required_dates), "manifest_id": manifest["manifest_id"]}
