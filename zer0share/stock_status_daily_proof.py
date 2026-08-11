"""Append-only daily evidence for post-baseline official ``stock_st`` coverage."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from zer0share.stock_status_coverage import APPROVED_OFFICIAL_PROVEN_END
from zer0share.stock_status_integrity import REQUIRED_OFFICIAL_COLUMNS, sha256_file


DAILY_PROOF_VERSION = 1
PROOF_RELATIVE_ROOT = Path("stock") / "stock_status_daily_proofs"
NORMAL_SYNC_MODE = "normal_sync"
POST_SYNC_RECOVERY_MODE = "post_sync_recovery"
_REQUIRED_KEYS = {
    "proof_version",
    "trade_date",
    "query_status",
    "partition_path",
    "row_count",
    "columns",
    "file_sha256",
    "generated_at",
    "mode",
    "sync_frontier",
    "body_digest",
}


def _canonical_digest(value: object) -> str:
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest().upper()


def _is_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 8 or not value.isdigit():
        return False
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError:
        return False
    return True


def _proof_path(data_dir: Path, trade_date: str) -> Path:
    return Path(data_dir) / PROOF_RELATIVE_ROOT / f"date={trade_date}" / "proof.json"


def _partition_path(data_dir: Path, trade_date: str) -> Path:
    return Path(data_dir) / "stock" / "stock_st" / f"date={trade_date}" / "data.parquet"


def _partition_relative_path(trade_date: str) -> str:
    return f"stock/stock_st/date={trade_date}/data.parquet"


def _partition_record(data_dir: Path, trade_date: str) -> dict[str, object]:
    path = _partition_path(data_dir, trade_date)
    if not path.is_file():
        raise ValueError(f"stock_st daily proof missing partition: {path}")
    try:
        parquet = pq.ParquetFile(path)
    except (OSError, ValueError) as exc:
        raise ValueError(f"stock_st daily proof unreadable partition: {path}") from exc
    columns = list(parquet.schema_arrow.names)
    if not REQUIRED_OFFICIAL_COLUMNS.issubset(columns):
        raise ValueError(f"stock_st daily proof schema missing required columns: {path}")
    trade_dates = parquet.read(columns=["trade_date"], use_threads=False).column(
        "trade_date"
    ).to_pylist()
    if any(str(value) != trade_date for value in trade_dates):
        raise ValueError(
            f"stock_st daily proof partition trade_date differs from physical date: {path}"
        )
    return {
        "partition_path": _partition_relative_path(trade_date),
        "row_count": int(parquet.metadata.num_rows),
        "columns": columns,
        "file_sha256": sha256_file(path),
    }


def _validate_request(trade_date: str, mode: str, sync_frontier: str) -> None:
    if not _is_date(trade_date) or trade_date <= APPROVED_OFFICIAL_PROVEN_END:
        raise ValueError(
            "stock_st daily proofs are append-only and require a date after the approved baseline"
        )
    if mode not in {NORMAL_SYNC_MODE, POST_SYNC_RECOVERY_MODE}:
        raise ValueError("stock_st daily proof mode is unsupported")
    if not _is_date(sync_frontier) or sync_frontier < trade_date:
        raise ValueError("stock_st daily proof sync_frontier must be a date at or after trade_date")
    if mode == NORMAL_SYNC_MODE and sync_frontier != trade_date:
        raise ValueError("normal_sync stock_st daily proof frontier must equal trade_date")


def build_stock_st_daily_proof(
    data_dir: Path,
    trade_date: str,
    *,
    mode: str,
    sync_frontier: str,
    generated_at: str | None = None,
) -> dict[str, object]:
    """Build proof data from an already-written ``stock_st`` partition.

    The caller must choose the mode.  In particular, recovery never infers a
    synchronization frontier from local files or metadata.
    """
    _validate_request(trade_date, mode, sync_frontier)
    body: dict[str, object] = {
        "proof_version": DAILY_PROOF_VERSION,
        "trade_date": trade_date,
        "query_status": "success",
        **_partition_record(Path(data_dir), trade_date),
        "generated_at": generated_at
        or datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "mode": mode,
        "sync_frontier": sync_frontier,
    }
    return {**body, "body_digest": _canonical_digest(body)}


def write_stock_st_daily_proof(
    data_dir: Path,
    trade_date: str,
    *,
    mode: str,
    sync_frontier: str,
) -> Path:
    """Exclusively create one immutable proof; never replace existing evidence."""
    proof = build_stock_st_daily_proof(
        data_dir, trade_date, mode=mode, sync_frontier=sync_frontier
    )
    target = _proof_path(Path(data_dir), trade_date)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("x", encoding="utf-8") as handle:
        handle.write(json.dumps(proof, ensure_ascii=False, indent=2) + "\n")
    return target


def write_normal_sync_stock_st_daily_proof(data_dir: Path, trade_date: str) -> Path | None:
    """Post-write hook for successful current-day syncs after the frozen baseline."""
    if trade_date <= APPROVED_OFFICIAL_PROVEN_END:
        return None
    return write_stock_st_daily_proof(
        data_dir, trade_date, mode=NORMAL_SYNC_MODE, sync_frontier=trade_date
    )


def verify_normal_sync_stock_st_daily_proof(
    data_dir: Path, trade_date: str
) -> dict[str, object] | None:
    """Verify existing post-baseline partitions before a sync may skip them."""
    if trade_date <= APPROVED_OFFICIAL_PROVEN_END:
        return None
    return verify_stock_st_daily_proof(data_dir, trade_date)


def write_post_sync_recovery_stock_st_daily_proof(
    data_dir: Path, trade_date: str, *, sync_frontier: str
) -> Path:
    """Explicitly add evidence for an already successful sync; no frontier is inferred."""
    return write_stock_st_daily_proof(
        data_dir,
        trade_date,
        mode=POST_SYNC_RECOVERY_MODE,
        sync_frontier=sync_frontier,
    )


def _valid_generated_at(value: object) -> bool:
    if not isinstance(value, str) or not value.endswith("Z"):
        return False
    try:
        datetime.fromisoformat(value.removesuffix("Z") + "+00:00")
    except ValueError:
        return False
    return True


def load_stock_st_daily_proof(data_dir: Path, trade_date: str) -> dict[str, object]:
    """Load and validate proof structure and its immutable body digest."""
    if not _is_date(trade_date) or trade_date <= APPROVED_OFFICIAL_PROVEN_END:
        raise ValueError("stock_st daily proof date is outside the append-only range")
    path = _proof_path(Path(data_dir), trade_date)
    if not path.is_file():
        raise FileNotFoundError(f"stock_st daily proof missing: {path}")
    try:
        proof = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"stock_st daily proof unreadable: {path}") from exc
    if not isinstance(proof, dict) or set(proof) != _REQUIRED_KEYS:
        raise ValueError("stock_st daily proof is incomplete")
    body = {key: value for key, value in proof.items() if key != "body_digest"}
    if proof["body_digest"] != _canonical_digest(body):
        raise ValueError("stock_st daily proof body digest mismatch")
    if (
        proof["proof_version"] != DAILY_PROOF_VERSION
        or proof["trade_date"] != trade_date
        or proof["query_status"] != "success"
        or proof["partition_path"] != _partition_relative_path(trade_date)
        or not isinstance(proof["row_count"], int)
        or proof["row_count"] < 0
        or not isinstance(proof["columns"], list)
        or not proof["columns"]
        or not all(isinstance(column, str) and column for column in proof["columns"])
        or len(set(proof["columns"])) != len(proof["columns"])
        or not REQUIRED_OFFICIAL_COLUMNS.issubset(proof["columns"])
        or not isinstance(proof["file_sha256"], str)
        or len(proof["file_sha256"]) != 64
        or any(char not in "0123456789ABCDEF" for char in proof["file_sha256"])
        or not _valid_generated_at(proof["generated_at"])
    ):
        raise ValueError("stock_st daily proof has invalid fields")
    _validate_request(trade_date, proof["mode"], proof["sync_frontier"])
    return proof


def verify_stock_st_daily_proof(data_dir: Path, trade_date: str) -> dict[str, object]:
    """Fail closed unless the proof and current physical partition match exactly."""
    proof = load_stock_st_daily_proof(data_dir, trade_date)
    actual = _partition_record(Path(data_dir), trade_date)
    for key in ("partition_path", "row_count", "columns", "file_sha256"):
        if proof[key] != actual[key]:
            raise ValueError(f"stock_st daily proof partition {key} mismatch for date: {trade_date}")
    return proof


def runtime_official_coverage_dates(data_dir: Path, daily_dates: list[str]) -> list[str]:
    """Return only post-baseline dates whose independent daily evidence verifies."""
    post_baseline = sorted({day for day in daily_dates if day > APPROVED_OFFICIAL_PROVEN_END})
    for trade_date in post_baseline:
        verify_stock_st_daily_proof(data_dir, trade_date)
    return post_baseline
