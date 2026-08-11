"""Append one verified trading day as an immutable tacolake release.

The previous release remains byte-for-byte visible at its original roots.  A
new release reuses unchanged files through same-volume hard links and copies
only the twelve new Raw/Derived partitions with exclusive creation.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from zer0share.tacolake_release import DEFAULT_RELEASE_ID, resolve_release
from zer0share.stock_status_daily_proof import (
    PROOF_RELATIVE_ROOT,
    verify_stock_st_daily_proof,
)
from zer0share.sync.calendar import ALL_EXCHANGES


_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

RAW_PARTITIONS = (
    ("stock_daily_kline", "stock/daily_kline", ("trade_date", "ts_code"), False),
    ("stock_adj_factor", "stock/adj_factor", ("trade_date", "ts_code"), False),
    ("stock_daily_basic", "stock/daily_basic", ("trade_date", "ts_code"), False),
    ("stock_stock_st", "stock/stock_st", ("trade_date", "ts_code"), True),
    ("stock_suspend_d", "stock/suspend_d", ("trade_date", "ts_code"), True),
    ("stock_stk_limit", "stock/stk_limit", ("trade_date", "ts_code"), False),
)

DERIVED_PARTITIONS = (
    ("stock_universe_univ_research_base", "stock/universe/name=univ_research_base", "legacy_research_base_v1"),
    ("stock_universe_univ_trade_base", "stock/universe/name=univ_trade_base", "legacy_trade_base_v1"),
    ("stock_universe_univ_trade_mainboard", "stock/universe/name=univ_trade_mainboard", "univ_trade_mainboard_v1"),
    ("stock_universe_univ_trade_hs300", "stock/universe/name=univ_trade_hs300", "univ_trade_hs300_v1"),
    ("stock_universe_univ_trade_zz500", "stock/universe/name=univ_trade_zz500", "univ_trade_zz500_v1"),
    ("stock_universe_univ_trade_zz1000", "stock/universe/name=univ_trade_zz1000", "univ_trade_zz1000_v1"),
)

# Every daily release reports all 18 migrated business datasets.  Current-state
# reference files may replace only their hard links inside the new staging tree;
# index weights are append-only by physical partition; vendor ST remains under
# its separate controlled import and is inherited by the daily publisher.
REFERENCE_DATASETS = (
    ("stock_basic", "stock/basic", "current_state_after_basic_sync"),
    ("stock_trade_cal", "stock/trade_cal", "current_or_annual_after_trade_cal_sync"),
    ("stock_stock_status_vendor", "stock/stock_status_vendor", "controlled_import_only"),
    ("stock_industry_sw_classify", "stock/industry/sw_classify", "explicit_industry_sync"),
    ("stock_industry_sw_member", "stock/industry/sw_member", "explicit_industry_sync"),
    ("index_index_weight", "index/index_weight", "physical_partitions_only"),
)

class DailyPublishError(RuntimeError):
    """Raised before an invalid or conflicting release becomes visible."""


def _validate_release_component(value: str, label: str) -> None:
    if not isinstance(value, str) or not _VERSION_RE.fullmatch(value):
        raise ValueError(f"invalid {label}: {value!r}")


def _relative(path: Path, root: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_write_exclusive(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")


def _json_write_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}-{time.time_ns()}")
    try:
        _json_write_exclusive(temporary, payload)
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def _validate_date(value: str) -> None:
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError as exc:
        raise ValueError("trade_date must use YYYYMMDD") from exc


def _clone_tree_hardlinks(source: Path, target: Path) -> dict[str, int]:
    if not source.is_dir():
        raise FileNotFoundError(f"previous release root not found: {source}")
    target.mkdir(parents=True, exist_ok=False)
    files = 0
    bytes_total = 0
    for current, directories, names in os.walk(source):
        current_path = Path(current)
        relative = current_path.relative_to(source)
        destination = target / relative
        for directory in directories:
            (destination / directory).mkdir(exist_ok=False)
        for name in names:
            old = current_path / name
            new = destination / name
            try:
                os.link(old, new)
            except OSError as exc:
                raise DailyPublishError(
                    f"hard-link clone failed; refusing a full duplicate: {old} -> {new}: {exc}"
                ) from exc
            files += 1
            bytes_total += old.stat().st_size
    return {"files": files, "logical_bytes": bytes_total}


def _schema_signature(path: Path) -> tuple[tuple[str, str, bool], ...]:
    return tuple(
        (field.name, str(field.type), field.nullable)
        for field in pq.ParquetFile(path).schema_arrow
    )


def _validate_partition(
    path: Path,
    trade_date: str,
    primary_key: tuple[str, ...],
    *,
    allow_empty: bool,
    previous: Path,
) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"required daily partition not found: {path}")
    parquet = pq.ParquetFile(path)
    rows = int(parquet.metadata.num_rows)
    if rows == 0 and not allow_empty:
        raise DailyPublishError(f"required daily partition is empty: {path}")
    names = set(parquet.schema_arrow.names)
    missing = set(primary_key) - names
    if missing:
        raise DailyPublishError(f"partition missing primary key fields {sorted(missing)}: {path}")
    if previous.is_file() and _schema_signature(path) != _schema_signature(previous):
        raise DailyPublishError(f"daily schema differs from previous partition: {path}")

    table = parquet.read(columns=list(primary_key), use_threads=False)
    records = table.to_pylist()
    keys: set[tuple[str, ...]] = set()
    for record in records:
        values = tuple(record[column] for column in primary_key)
        if any(value is None for value in values):
            raise DailyPublishError(f"null primary key value: {path}")
        text = tuple(str(value) for value in values)
        if text in keys:
            raise DailyPublishError(f"duplicate primary key: {path}: {text}")
        keys.add(text)
        if "trade_date" in primary_key and str(record["trade_date"]) != trade_date:
            raise DailyPublishError(f"trade_date differs from partition: {path}")
    return {"rows": rows, "bytes": path.stat().st_size, "sha256": _sha256(path)}


def _copy_exclusive(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as reader, target.open("xb") as writer:
        shutil.copyfileobj(reader, writer, length=1024 * 1024)
    shutil.copystat(source, target)


def _replace_staging_hardlink(source: Path, target: Path) -> None:
    """Replace only a staging-tree hard link; the immutable parent stays intact."""
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.refresh-{os.getpid()}-{time.time_ns()}")
    try:
        _copy_exclusive(source, temporary)
        os.replace(temporary, target)
        shutil.copystat(source, target)
    finally:
        if temporary.exists():
            temporary.unlink()


def _parquet_inventory(root: Path) -> dict[str, Path]:
    if not root.is_dir():
        raise FileNotFoundError(f"reference dataset root not found: {root}")
    return {
        path.relative_to(root).as_posix(): path
        for path in sorted(root.rglob("*.parquet"))
        if path.is_file()
    }


def _validate_new_index_weight_partition(path: Path, relative: str) -> str:
    match = re.fullmatch(r"index_code=[^/]+/date=(\d{8})/data\.parquet", relative)
    if match is None:
        raise DailyPublishError(f"unexpected index_weight physical path: {relative}")
    trade_date = match.group(1)
    parquet = pq.ParquetFile(path)
    if "trade_date" not in parquet.schema_arrow.names:
        raise DailyPublishError(f"index_weight partition missing trade_date: {path}")
    values = parquet.read(columns=["trade_date"], use_threads=False).column("trade_date").to_pylist()
    if any(str(value) != trade_date for value in values):
        raise DailyPublishError(f"index_weight trade_date differs from physical partition: {path}")
    return trade_date


def _reference_refresh_records(
    source_root: Path,
    previous_raw_root: Path,
    *,
    stage_raw_root: Path | None = None,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for dataset_id, relative_root, policy in REFERENCE_DATASETS:
        previous_dir = previous_raw_root / relative_root
        previous_files = _parquet_inventory(previous_dir)
        if dataset_id == "stock_stock_status_vendor":
            records.append(
                {
                    "dataset_id": dataset_id,
                    "role": "raw",
                    "refresh_status": "inherited",
                    "refresh_policy": policy,
                    "physical_files": len(previous_files),
                    "refreshed_files": 0,
                    "refreshed_bytes": 0,
                    "changed_paths": [],
                }
            )
            continue

        source_dir = source_root / relative_root
        source_files = _parquet_inventory(source_dir)
        if dataset_id == "stock_trade_cal":
            expected = {
                f"exchange={exchange}/data.parquet" for exchange in ALL_EXCHANGES
            }
            if set(previous_files) != expected:
                raise DailyPublishError(
                    "parent trade_cal must contain exactly the 8 governed exchanges"
                )
            if set(source_files) != expected:
                raise DailyPublishError(
                    "source trade_cal must contain exactly the 8 governed exchanges"
                )
        missing = sorted(set(previous_files) - set(source_files))
        if missing:
            raise DailyPublishError(
                f"reference source would remove inherited files for {dataset_id}: {missing[:5]}"
            )

        changed: list[str] = []
        copied_bytes = 0
        physical_dates: list[str] = []
        for relative, source_path in source_files.items():
            previous_path = previous_files.get(relative)
            if previous_path is not None:
                if _sha256(source_path) == _sha256(previous_path):
                    continue
                if dataset_id == "index_index_weight":
                    raise DailyPublishError(
                        f"existing index_weight physical partition drifted: {relative}"
                    )
                if _schema_signature(source_path) != _schema_signature(previous_path):
                    raise DailyPublishError(
                        f"reference schema differs from parent for {dataset_id}: {relative}"
                    )
            elif dataset_id == "index_index_weight":
                physical_dates.append(_validate_new_index_weight_partition(source_path, relative))

            changed.append(relative)
            copied_bytes += source_path.stat().st_size
            if stage_raw_root is not None:
                destination = stage_raw_root / relative_root / relative
                if destination.exists():
                    _replace_staging_hardlink(source_path, destination)
                else:
                    _copy_exclusive(source_path, destination)

        records.append(
            {
                "dataset_id": dataset_id,
                "role": "raw",
                "refresh_status": "refreshed" if changed else "inherited",
                "refresh_policy": policy,
                "physical_files": len(source_files),
                "refreshed_files": len(changed),
                "refreshed_bytes": copied_bytes,
                "changed_paths": changed,
                **(
                    {"physical_dates_added": sorted(physical_dates)}
                    if dataset_id == "index_index_weight"
                    else {}
                ),
            }
        )
    return records


def _daily_proof_refresh(
    source_root: Path,
    previous_raw_root: Path,
    through_date: str,
    *,
    stage_raw_root: Path | None = None,
) -> dict[str, Any]:
    source_proof_root = source_root / PROOF_RELATIVE_ROOT
    source_proofs: dict[str, Path] = {}
    if source_proof_root.is_dir():
        for path in sorted(source_proof_root.glob("date=*/proof.json")):
            trade_date = path.parent.name.removeprefix("date=")
            if len(trade_date) == 8 and trade_date.isdigit() and trade_date <= through_date:
                source_proofs[trade_date] = path
    if through_date not in source_proofs:
        raise FileNotFoundError(
            f"stock_st daily proof missing: {source_proof_root / f'date={through_date}' / 'proof.json'}"
        )

    added: list[str] = []
    added_bytes = 0
    current_stats: dict[str, Any] | None = None
    for trade_date, source_path in source_proofs.items():
        proof = verify_stock_st_daily_proof(source_root, trade_date)
        relative = PROOF_RELATIVE_ROOT / f"date={trade_date}" / "proof.json"
        previous_path = previous_raw_root / relative
        source_hash = _sha256(source_path)
        if previous_path.is_file():
            if _sha256(previous_path) != source_hash:
                raise DailyPublishError(
                    f"existing stock_st daily proof drifted: {relative.as_posix()}"
                )
        else:
            added.append(relative.as_posix())
            added_bytes += source_path.stat().st_size
            if stage_raw_root is not None:
                _copy_exclusive(source_path, stage_raw_root / relative)
        if trade_date == through_date:
            current_stats = {
                "proof_sha256": source_hash,
                "proof_bytes": source_path.stat().st_size,
                "proof_body_digest": proof["body_digest"],
            }
    if current_stats is None:
        raise DailyPublishError("current stock_st daily proof was not verified")
    return {
        "current": current_stats,
        "added_paths": added,
        "added_files": len(added),
        "added_bytes": added_bytes,
    }


def _previous_partition(root: Path, relative: str, previous_date: str) -> Path:
    return root / relative / f"date={previous_date}" / "data.parquet"


def _ts_codes(source: Path, relative: str, trade_date: str) -> set[str]:
    path = source / relative / f"date={trade_date}" / "data.parquet"
    table = pq.read_table(path, columns=["ts_code"])
    return {str(value) for value in table.column("ts_code").to_pylist() if value is not None}


def _validate_cross_dataset_keys(source: Path, trade_date: str) -> None:
    daily = _ts_codes(source, "stock/daily_kline", trade_date)
    daily_basic = _ts_codes(source, "stock/daily_basic", trade_date)
    adj_factor = _ts_codes(source, "stock/adj_factor", trade_date)
    stk_limit = _ts_codes(source, "stock/stk_limit", trade_date)
    if daily != daily_basic:
        raise DailyPublishError("daily_kline and daily_basic security keys differ")
    if not daily.issubset(adj_factor):
        raise DailyPublishError("adj_factor does not cover every daily_kline security")
    if not daily.issubset(stk_limit):
        raise DailyPublishError("stk_limit does not cover every daily_kline security")


def inspect_daily_tacolake_release(
    lake_root: str | Path,
    source_root: str | Path,
    trade_date: str,
    *,
    release_version: str,
    release_id: str = DEFAULT_RELEASE_ID,
) -> dict[str, Any]:
    """Validate one daily delta without creating directories or files."""
    _validate_date(trade_date)
    _validate_release_component(release_id, "release_id")
    _validate_release_component(release_version, "release_version")
    lake = Path(lake_root).resolve()
    source = Path(source_root).resolve()
    if not lake.is_dir() or not source.is_dir():
        raise FileNotFoundError("lake_root and source_root must both exist")
    previous = resolve_release(lake, release_id=release_id)
    previous_date = previous.data_version.rsplit("@", 1)[-1]
    _validate_date(previous_date)
    if trade_date <= previous_date:
        raise DailyPublishError(
            f"trade_date must be newer than active data version: {trade_date} <= {previous_date}"
        )

    final_raw = lake / "data/raw/a_share/source=zer0share" / f"snapshot={release_version}"
    final_derived = lake / "data/derived/a_share/universe_releases" / f"release={release_version}"
    final_release = lake / "data/releases" / release_id / release_version
    if final_raw.exists() or final_derived.exists() or final_release.exists():
        raise DailyPublishError("daily release target already exists")

    reference_datasets = _reference_refresh_records(source, previous.raw_root)
    proof_refresh = _daily_proof_refresh(source, previous.raw_root, trade_date)
    proof_stats = proof_refresh["current"]
    datasets: list[dict[str, Any]] = []
    for dataset_id, relative, primary_key, allow_empty in RAW_PARTITIONS:
        src = source / relative / f"date={trade_date}" / "data.parquet"
        stats = _validate_partition(
            src,
            trade_date,
            primary_key,
            allow_empty=allow_empty,
            previous=_previous_partition(previous.raw_root, relative, previous_date),
        )
        record = {
            "dataset_id": dataset_id,
            "role": "raw",
            "refresh_status": "refreshed",
            "refresh_policy": "daily_physical_partition",
            **stats,
        }
        if dataset_id == "stock_stock_st":
            record.update(proof_stats)
        datasets.append(record)
    for dataset_id, source_relative, target_relative in DERIVED_PARTITIONS:
        src = source / source_relative / f"date={trade_date}" / "data.parquet"
        stats = _validate_partition(
            src,
            trade_date,
            ("trade_date", "universe", "ts_code"),
            allow_empty=False,
            previous=_previous_partition(previous.derived_root, target_relative, previous_date),
        )
        datasets.append(
            {
                "dataset_id": dataset_id,
                "role": "derived",
                "refresh_status": "refreshed",
                "refresh_policy": "daily_membership_partition",
                **stats,
            }
        )
    datasets.extend(reference_datasets)
    counts = {
        item["dataset_id"]: item["rows"] for item in datasets if "rows" in item
    }
    if counts["stock_daily_kline"] != counts["stock_daily_basic"]:
        raise DailyPublishError("daily_kline and daily_basic row counts differ")
    _validate_cross_dataset_keys(source, trade_date)
    for dataset_id, rows in counts.items():
        if dataset_id.startswith("stock_universe_") and rows > counts["stock_daily_kline"]:
            raise DailyPublishError(f"universe rows exceed daily market rows: {dataset_id}")
    return {
        "status": "ready",
        "mode": "dry_run",
        "would_mutate": False,
        "release_version": release_version,
        "trade_date": trade_date,
        "parent_release_version": previous.release_version,
        "parent_data_version": previous.data_version,
        "planned_raw_root": _relative(final_raw, lake),
        "planned_derived_root": _relative(final_derived, lake),
        "new_partition_files": len(RAW_PARTITIONS) + len(DERIVED_PARTITIONS),
        "new_partition_bytes": sum(item.get("bytes", 0) for item in datasets),
        "new_partition_rows": sum(item.get("rows", 0) for item in datasets),
        "new_governance_files": proof_refresh["added_files"],
        "new_governance_bytes": proof_refresh["added_bytes"],
        "new_governance_paths": proof_refresh["added_paths"],
        "reference_refreshed_files": sum(
            item.get("refreshed_files", 0) for item in reference_datasets
        ),
        "reference_refreshed_bytes": sum(
            item.get("refreshed_bytes", 0) for item in reference_datasets
        ),
        "datasets": datasets,
    }


def _load_json_object(path: Path, label: str) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise DailyPublishError(f"{label} is unreadable: {path}") from exc
    if not isinstance(payload, dict):
        raise DailyPublishError(f"{label} must be a JSON object: {path}")
    return payload


def _lake_relative_file(lake: Path, relative: object, label: str) -> Path:
    if not isinstance(relative, str) or not relative:
        raise DailyPublishError(f"existing release is missing {label}")
    candidate = (lake / relative).resolve()
    try:
        candidate.relative_to(lake)
    except ValueError as exc:
        raise DailyPublishError(f"existing release {label} escapes lake root") from exc
    return candidate


def _reuse_or_recover_existing_release(
    lake: Path,
    release_id: str,
    release_version: str,
    trade_date: str,
) -> dict[str, Any]:
    existing = inspect_existing_daily_tacolake_release(
        lake,
        trade_date,
        release_id=release_id,
        release_version=release_version,
    )
    release = resolve_release(lake, release_id=release_id, release_version=release_version)
    manifest = existing["manifest"]
    quality = existing["quality_summary"]

    operational_base = lake / "data" / "releases" / release_id
    active_path = operational_base / "active.json"
    manifest_relative = _relative(release.manifest_path, lake)
    if existing["active_pointer_exact"]:
        resolve_release(lake, release_id=release_id)
        return {
            "status": "reused",
            "manifest": manifest,
            "release_version": release_version,
            "quality_summary": quality,
        }

    previous = resolve_release(lake, release_id=release_id)
    active = {
        "manifest_type": "active_release_pointer",
        "release_id": release_id,
        "release_version": release_version,
        "manifest": manifest_relative,
        "previous_manifest": _relative(previous.manifest_path, lake),
        "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "recovery": "validated_complete_release_after_pointer_gap",
    }
    _json_write_atomic(active_path, active)
    resolve_release(lake, release_id=release_id)
    return {
        "status": "recovered_active",
        "manifest": manifest,
        "release_version": release_version,
        "quality_summary": quality,
    }


def inspect_existing_daily_tacolake_release(
    lake_root: str | Path,
    trade_date: str,
    *,
    release_id: str = DEFAULT_RELEASE_ID,
    release_version: str,
) -> dict[str, Any]:
    """Read-only validation shared by same-day short-circuit and recovery."""
    _validate_date(trade_date)
    _validate_release_component(release_id, "release_id")
    _validate_release_component(release_version, "release_version")
    lake = Path(lake_root).resolve()
    release = resolve_release(
        lake, release_id=release_id, release_version=release_version
    )
    expected_data_version = f"zer0share-tacolake-v1@{trade_date}"
    if release.data_version != expected_data_version:
        raise DailyPublishError(
            "existing release data_version does not match requested trade_date"
        )
    manifest = _load_json_object(release.manifest_path, "existing release manifest")
    quality_path = _lake_relative_file(
        lake, manifest.get("quality_summary"), "quality_summary"
    )
    quality = _load_json_object(quality_path, "existing release quality summary")
    if (
        quality.get("manifest_type") != "quality_summary"
        or quality.get("release_id") != release_id
        or quality.get("release_version") != release_version
        or quality.get("data_version") != expected_data_version
        or quality.get("status") != "passed"
        or quality.get("failed_gates") != 0
        or quality.get("dataset_count") != 18
    ):
        raise DailyPublishError("existing release quality summary is not reusable")

    manifest_relative = _relative(release.manifest_path, lake)
    active_path = lake / "data" / "releases" / release_id / "active.json"
    active_pointer_exact = False
    if active_path.is_file():
        try:
            active = _load_json_object(active_path, "active release pointer")
        except DailyPublishError:
            active = {}
        active_pointer_exact = (
            active.get("manifest_type") == "active_release_pointer"
            and active.get("release_id") == release_id
            and active.get("release_version") == release_version
            and active.get("manifest") == manifest_relative
        )
    return {
        "release_version": release_version,
        "data_version": expected_data_version,
        "manifest": manifest,
        "quality_summary": quality,
        "active_pointer_exact": active_pointer_exact,
    }


def publish_daily_tacolake_release(
    lake_root: str | Path,
    source_root: str | Path,
    trade_date: str,
    *,
    release_version: str,
    release_id: str = DEFAULT_RELEASE_ID,
    failure_injection: str | None = None,
) -> dict[str, Any]:
    """Create and atomically activate one immutable daily release."""
    _validate_date(trade_date)
    _validate_release_component(release_id, "release_id")
    _validate_release_component(release_version, "release_version")
    if failure_injection not in {None, "after_release_rename"}:
        raise ValueError("unsupported daily publish failure injection")
    lake = Path(lake_root).resolve()
    source = Path(source_root).resolve()
    if not lake.is_dir() or not source.is_dir():
        raise FileNotFoundError("lake_root and source_root must both exist")

    operational_base = lake / "data" / "releases" / release_id
    final_release = operational_base / release_version
    if final_release.is_dir():
        return _reuse_or_recover_existing_release(
            lake, release_id, release_version, trade_date
        )

    inspect_daily_tacolake_release(
        lake,
        source,
        trade_date,
        release_version=release_version,
        release_id=release_id,
    )

    previous = resolve_release(lake, release_id=release_id)
    previous_date = previous.data_version.rsplit("@", 1)[-1]
    _validate_date(previous_date)
    if trade_date <= previous_date:
        raise DailyPublishError(
            f"trade_date must be newer than active data version: {trade_date} <= {previous_date}"
        )

    raw_parent = lake / "data" / "raw" / "a_share" / "source=zer0share"
    # The bootstrap release points at ``universe_v1`` itself, so daily snapshots
    # must be siblings outside that tree; staging inside the source would make a
    # recursive hard-link clone.
    derived_parent = lake / "data" / "derived" / "a_share" / "universe_releases"
    final_raw = raw_parent / f"snapshot={release_version}"
    final_derived = derived_parent / f"release={release_version}"
    if final_raw.exists() or final_derived.exists():
        raise DailyPublishError("daily release target already exists without a completed manifest")

    token = f"{os.getpid()}-{time.time_ns()}"
    stage_raw = raw_parent / f".staging-{release_version}-{token}"
    stage_derived = derived_parent / f".staging-{release_version}-{token}"
    clone_raw = _clone_tree_hardlinks(previous.raw_root, stage_raw)
    clone_derived = _clone_tree_hardlinks(previous.derived_root, stage_derived)
    reference_datasets = _reference_refresh_records(
        source, previous.raw_root, stage_raw_root=stage_raw
    )
    proof_refresh = _daily_proof_refresh(
        source, previous.raw_root, trade_date, stage_raw_root=stage_raw
    )
    proof_stats = proof_refresh["current"]

    datasets: list[dict[str, Any]] = []
    for dataset_id, relative, primary_key, allow_empty in RAW_PARTITIONS:
        src = source / relative / f"date={trade_date}" / "data.parquet"
        old = _previous_partition(previous.raw_root, relative, previous_date)
        stats = _validate_partition(
            src, trade_date, primary_key, allow_empty=allow_empty, previous=old
        )
        dst = stage_raw / relative / f"date={trade_date}" / "data.parquet"
        _copy_exclusive(src, dst)
        if _sha256(dst) != stats["sha256"]:
            raise DailyPublishError(f"Raw copy hash mismatch: {dataset_id}")
        record = {
            "dataset_id": dataset_id,
            "role": "raw",
            "refresh_status": "refreshed",
            "refresh_policy": "daily_physical_partition",
            **stats,
        }
        if dataset_id == "stock_stock_st":
            record.update(proof_stats)
        datasets.append(record)

    for dataset_id, source_relative, target_relative in DERIVED_PARTITIONS:
        src = source / source_relative / f"date={trade_date}" / "data.parquet"
        old = _previous_partition(previous.derived_root, target_relative, previous_date)
        stats = _validate_partition(
            src,
            trade_date,
            ("trade_date", "universe", "ts_code"),
            allow_empty=False,
            previous=old,
        )
        dst = stage_derived / target_relative / f"date={trade_date}" / "data.parquet"
        _copy_exclusive(src, dst)
        if _sha256(dst) != stats["sha256"]:
            raise DailyPublishError(f"Derived copy hash mismatch: {dataset_id}")
        datasets.append(
            {
                "dataset_id": dataset_id,
                "role": "derived",
                "refresh_status": "refreshed",
                "refresh_policy": "daily_membership_partition",
                **stats,
            }
        )

    datasets.extend(reference_datasets)

    counts = {
        item["dataset_id"]: item["rows"] for item in datasets if "rows" in item
    }
    if counts["stock_daily_kline"] != counts["stock_daily_basic"]:
        raise DailyPublishError("daily_kline and daily_basic row counts differ")
    _validate_cross_dataset_keys(source, trade_date)
    for dataset_id, rows in counts.items():
        if dataset_id.startswith("stock_universe_") and rows > counts["stock_daily_kline"]:
            raise DailyPublishError(f"universe rows exceed daily market rows: {dataset_id}")

    os.rename(stage_raw, final_raw)
    os.rename(stage_derived, final_derived)

    data_version = f"zer0share-tacolake-v1@{trade_date}"
    release_stage = operational_base / f".staging-{release_version}-{token}"
    release_stage.mkdir(parents=True, exist_ok=False)
    release_relative = _relative(final_release, lake)
    validation = {
        "manifest_type": "validation_manifest",
        "release_id": release_id,
        "release_version": release_version,
        "data_version": data_version,
        "status": "passed",
        "decision": "accepted",
        "gates": [
            {"gate_id": "active_parent_verified", "status": "pass"},
            {"gate_id": "immutable_snapshot_targets", "status": "pass"},
            {"gate_id": "source_target_sha256_identity", "status": "pass"},
            {"gate_id": "schema_compatible_with_parent", "status": "pass"},
            {"gate_id": "primary_key_unique_non_null", "status": "pass"},
            {"gate_id": "partition_date_consistency", "status": "pass"},
            {"gate_id": "cross_dataset_key_coverage", "status": "pass"},
            {"gate_id": "derived_membership_bounded", "status": "pass"},
            {"gate_id": "stock_st_daily_proof", "status": "pass"},
            {"gate_id": "dataset_refresh_contract", "status": "pass"},
        ],
        "datasets": datasets,
    }
    quality = {
        "manifest_type": "quality_summary",
        "release_id": release_id,
        "release_version": release_version,
        "data_version": data_version,
        "status": "passed",
        "gate_count": 10,
        "passed_gates": 10,
        "failed_gates": 0,
        "issue_count": 0,
        "dataset_count": len(datasets),
    }
    lineage = {
        "manifest_type": "lineage_record",
        "release_version": release_version,
        "data_version": data_version,
        "parent_manifest": _relative(previous.manifest_path, lake),
        "source_root": str(source),
        "transformation": "hard-link immutable parent snapshot; exclusive-copy validated daily partitions and changed references",
        "dataset_refresh": datasets,
    }
    evidence = {
        "manifest_type": "daily_evidence",
        "release_version": release_version,
        "trade_date": trade_date,
        "parent_release_version": previous.release_version,
        "parent_raw_reused": clone_raw,
        "parent_derived_reused": clone_derived,
        "new_partition_files": len(RAW_PARTITIONS) + len(DERIVED_PARTITIONS),
        "new_partition_bytes": sum(item.get("bytes", 0) for item in datasets),
        "new_partition_rows": sum(item.get("rows", 0) for item in datasets),
        "new_governance_files": proof_refresh["added_files"],
        "new_governance_bytes": proof_refresh["added_bytes"],
        "new_governance_paths": proof_refresh["added_paths"],
        "reference_refreshed_files": sum(
            item.get("refreshed_files", 0) for item in reference_datasets
        ),
        "reference_refreshed_bytes": sum(
            item.get("refreshed_bytes", 0) for item in reference_datasets
        ),
        "dataset_refresh": datasets,
        "network_used_by_publish": False,
        "overwrite": False,
    }
    manifest = {
        "manifest_type": "a_share_release",
        "release_id": release_id,
        "release_version": release_version,
        "status": "verified",
        "contract_version": "1.0.0",
        "data_version": data_version,
        "raw_root": _relative(final_raw, lake),
        "derived_root": _relative(final_derived, lake),
        "validation_manifest": f"{release_relative}/validation.json",
        "lineage": f"{release_relative}/lineage.json",
        "evidence": f"{release_relative}/evidence.json",
        "quality_summary": f"{release_relative}/quality_summary.json",
        "dataset_refresh": [
            {
                "dataset_id": item["dataset_id"],
                "refresh_status": item["refresh_status"],
                "refresh_policy": item["refresh_policy"],
            }
            for item in datasets
        ],
    }
    for name, payload in (
        ("validation.json", validation),
        ("lineage.json", lineage),
        ("evidence.json", evidence),
        ("quality_summary.json", quality),
        ("manifest.json", manifest),
    ):
        _json_write_exclusive(release_stage / name, payload)
    operational_base.mkdir(parents=True, exist_ok=True)
    os.rename(release_stage, final_release)
    if failure_injection == "after_release_rename":
        raise DailyPublishError("injected failure after release rename before active switch")

    active = {
        "manifest_type": "active_release_pointer",
        "release_id": release_id,
        "release_version": release_version,
        "manifest": f"{release_relative}/manifest.json",
        "previous_manifest": _relative(previous.manifest_path, lake),
        "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    }
    _json_write_atomic(operational_base / "active.json", active)
    return {
        "status": "published",
        "release_version": release_version,
        "data_version": data_version,
        "manifest": manifest,
        "quality_summary": quality,
        "evidence": evidence,
    }
