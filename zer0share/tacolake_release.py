"""Resolve one verified tacolake A-share release without Raw fallback."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any


DEFAULT_RELEASE_ID = "a-share-daily-v1"
_RELEASE_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


@dataclass(frozen=True)
class TacolakeRelease:
    lake_root: Path
    release_id: str
    release_version: str
    data_version: str
    manifest_path: Path
    raw_root: Path
    derived_root: Path


def _load_json(path: Path, label: str) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"{label} not found: {path}")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid {label}: {path}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"invalid {label}: expected JSON object")
    return payload


def _inside(root: Path, relative: str, label: str) -> Path:
    candidate = (root / relative).resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"{label} escapes tacolake root: {relative}") from exc
    return candidate


def resolve_release(
    lake_root: str | Path,
    *,
    release_id: str = DEFAULT_RELEASE_ID,
    release_version: str | None = None,
) -> TacolakeRelease:
    """Resolve the active or explicitly pinned verified release."""
    if not isinstance(release_id, str) or not _RELEASE_COMPONENT_RE.fullmatch(release_id):
        raise ValueError(f"invalid release_id: {release_id!r}")
    if release_version is not None and (
        not isinstance(release_version, str)
        or not _RELEASE_COMPONENT_RE.fullmatch(release_version)
    ):
        raise ValueError(f"invalid release_version: {release_version!r}")
    root = Path(lake_root).resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"tacolake root not found: {root}")
    operational_dir = root / "data" / "releases" / release_id
    governed_dir = root / "manifests" / "releases" / release_id
    if release_version is None:
        release_dir = operational_dir if (operational_dir / "active.json").is_file() else governed_dir
        pointer = _load_json(release_dir / "active.json", "active release pointer")
        if pointer.get("manifest_type") != "active_release_pointer":
            raise ValueError("active release pointer has an unknown manifest_type")
        if pointer.get("release_id") != release_id:
            raise ValueError("active release pointer release_id mismatch")
        manifest_path = _inside(root, pointer.get("manifest", ""), "release manifest")
        expected_version = pointer.get("release_version")
    else:
        operational_manifest = operational_dir / release_version / "manifest.json"
        release_dir = operational_dir if operational_manifest.is_file() else governed_dir
        manifest_path = release_dir / release_version / "manifest.json"
        expected_version = release_version

    manifest = _load_json(manifest_path, "release manifest")
    required = {
        "manifest_type": "a_share_release",
        "release_id": release_id,
        "status": "verified",
        "contract_version": "1.0.0",
    }
    for field, expected in required.items():
        if manifest.get(field) != expected:
            raise ValueError(f"release manifest {field} mismatch")
    actual_version = manifest.get("release_version")
    if not actual_version or actual_version != expected_version:
        raise ValueError("release manifest release_version mismatch")
    data_version = manifest.get("data_version")
    if not isinstance(data_version, str) or not data_version:
        raise ValueError("release manifest data_version is required")

    raw_root = _inside(root, manifest.get("raw_root", ""), "Raw root")
    derived_root = _inside(root, manifest.get("derived_root", ""), "Derived root")
    if not raw_root.is_dir() or not derived_root.is_dir():
        raise FileNotFoundError("verified release data roots are not available")
    validation_path = _inside(
        root, manifest.get("validation_manifest", ""), "validation manifest"
    )
    validation = _load_json(validation_path, "validation manifest")
    if validation.get("decision") != "accepted":
        raise ValueError("release validation decision is not accepted")
    if validation.get("release_version") != actual_version:
        raise ValueError("release validation version mismatch")
    return TacolakeRelease(
        lake_root=root,
        release_id=release_id,
        release_version=actual_version,
        data_version=data_version,
        manifest_path=manifest_path,
        raw_root=raw_root,
        derived_root=derived_root,
    )
