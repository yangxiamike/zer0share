"""Fail-closed automatic selection for one post-sync tacolake publication."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

from zer0share.daily_tacolake_publish import (
    _validate_release_component,
    inspect_daily_tacolake_release,
    inspect_existing_daily_tacolake_release,
    publish_daily_tacolake_release,
)
from zer0share.tacolake_release import DEFAULT_RELEASE_ID, resolve_release


def _relative(path: Path, root: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _inside_lake(lake: Path, relative: object, label: str) -> Path:
    if not isinstance(relative, str) or not relative:
        raise ValueError(f"{label} path is required")
    candidate = (lake / relative).resolve()
    try:
        candidate.relative_to(lake)
    except ValueError as exc:
        raise ValueError(f"{label} escapes tacolake root: {relative}") from exc
    return candidate


def inspect_daily_publish_residue(
    lake_root: str | Path,
    trade_date: str,
    *,
    release_id: str = DEFAULT_RELEASE_ID,
) -> dict[str, Any]:
    """Classify occupied versions and staging without deleting or moving anything."""
    _validate_release_component(release_id, "release_id")
    lake = Path(lake_root).resolve()
    locations = {
        "operational_release": lake / "data/releases" / release_id,
        "governed_release": lake / "manifests/releases" / release_id,
        "raw": lake / "data/raw/a_share/source=zer0share",
        "derived": lake / "data/derived/a_share/universe_releases",
    }
    versions: set[str] = set()
    staging: list[dict[str, str]] = []
    for role, root in locations.items():
        if not root.is_dir():
            continue
        for path in root.iterdir():
            name = path.name
            if name.startswith(f".staging-{trade_date}"):
                staging.append(
                    {
                        "role": role,
                        "path": _relative(path, lake),
                        "classification": "staging_residue",
                        "recovery_advice": "inspect manually; do not auto-delete",
                    }
                )
                continue
            candidate = name.removeprefix("snapshot=").removeprefix("release=")
            if candidate.startswith(f"{trade_date}-v"):
                versions.add(candidate)

    try:
        active_version = resolve_release(lake, release_id=release_id).release_version
    except Exception:
        active_version = None

    occupied: list[dict[str, Any]] = []
    for version in sorted(versions):
        paths = {
            "operational_release": locations["operational_release"] / version,
            "governed_release": locations["governed_release"] / version,
            "raw": locations["raw"] / f"snapshot={version}",
            "derived": locations["derived"] / f"release={version}",
        }
        existing = {
            role: _relative(path, lake) for role, path in paths.items() if path.exists()
        }
        complete = False
        validation_error = None
        try:
            release = resolve_release(lake, release_id=release_id, release_version=version)
            manifest = json.loads(release.manifest_path.read_text(encoding="utf-8"))
            quality_path = _inside_lake(
                lake, manifest.get("quality_summary"), "quality summary"
            )
            quality = json.loads(quality_path.read_text(encoding="utf-8"))
            complete = (
                quality.get("manifest_type") == "quality_summary"
                and quality.get("release_id") == release_id
                and quality.get("release_version") == version
                and quality.get("data_version") == release.data_version
                and quality.get("status") == "passed"
                and quality.get("failed_gates") == 0
                and quality.get("dataset_count") == 18
            )
        except Exception as exc:
            validation_error = str(exc)

        if complete and version == active_version:
            classification = "complete_active"
            advice = "no recovery needed"
        elif complete:
            classification = "complete_inactive_orphan"
            advice = "validate and reactivate explicitly, or let automatic publish choose a new version"
        else:
            classification = "partial_orphan"
            advice = "preserve for diagnosis; publish a new version after fixing the cause"
        occupied.append(
            {
                "release_version": version,
                "classification": classification,
                "paths": existing,
                "validation_error": validation_error,
                "recovery_advice": advice,
            }
        )
    return {
        "trade_date": trade_date,
        "active_release_version": active_version,
        "occupied_versions": occupied,
        "staging": sorted(staging, key=lambda item: (item["role"], item["path"])),
        "automatic_deletion": False,
    }


def next_release_version(
    lake_root: str | Path,
    trade_date: str,
    *,
    release_id: str = DEFAULT_RELEASE_ID,
) -> str:
    _validate_release_component(release_id, "release_id")
    lake = Path(lake_root).resolve()
    for revision in range(1, 1000):
        version = f"{trade_date}-v{revision}"
        paths = (
            lake / "data/releases" / release_id / version,
            lake / "manifests/releases" / release_id / version,
            lake / "data/raw/a_share/source=zer0share" / f"snapshot={version}",
            lake / "data/derived/a_share/universe_releases" / f"release={version}",
        )
        if not any(path.exists() for path in paths):
            return version
    raise RuntimeError(f"no free release revision for {trade_date}")


def run_automatic_daily_publish(
    lake_root: str | Path,
    source_root: str | Path,
    trade_date: str,
    *,
    is_trade_day: Callable[[str], bool],
    execute: bool = False,
) -> dict[str, Any]:
    lake = Path(lake_root).resolve()
    if not is_trade_day(trade_date):
        return {
            "status": "skipped_non_trading_day",
            "trade_date": trade_date,
            "would_mutate": False,
        }
    active = resolve_release(lake)
    active_date = active.data_version.rsplit("@", 1)[-1]
    if active_date == trade_date:
        existing = inspect_existing_daily_tacolake_release(
            lake, trade_date, release_version=active.release_version
        )
        residue = inspect_daily_publish_residue(lake, trade_date)
        if existing["active_pointer_exact"]:
            return {
                "status": "already_current",
                "trade_date": trade_date,
                "release_version": active.release_version,
                "data_version": active.data_version,
                "would_mutate": False,
                "recovery_diagnostics": residue,
            }
        if not execute:
            return {
                "status": "ready_recover_active",
                "trade_date": trade_date,
                "release_version": active.release_version,
                "data_version": active.data_version,
                "would_mutate": True,
                "recovery_diagnostics": residue,
            }
        result = publish_daily_tacolake_release(
            lake,
            source_root,
            trade_date,
            release_version=active.release_version,
        )
        return {**result, "recovery_diagnostics": residue}
    if active_date > trade_date:
        raise RuntimeError(
            f"active data version is newer than requested date: {active_date} > {trade_date}"
        )
    version = next_release_version(lake, trade_date)
    residue = inspect_daily_publish_residue(lake, trade_date, release_id=DEFAULT_RELEASE_ID)
    preview = inspect_daily_tacolake_release(
        lake, source_root, trade_date, release_version=version
    )
    if not execute:
        return {**preview, "recovery_diagnostics": residue}
    result = publish_daily_tacolake_release(
        lake, source_root, trade_date, release_version=version
    )
    return {**result, "recovery_diagnostics": residue}
