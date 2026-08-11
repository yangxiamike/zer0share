import json
import os
from pathlib import Path

import pandas as pd
import pytest

from zer0share.daily_tacolake_publish import (
    DailyPublishError,
    DERIVED_PARTITIONS,
    RAW_PARTITIONS,
    inspect_daily_tacolake_release,
    publish_daily_tacolake_release,
)
from zer0share.tacolake_release import resolve_release


def _frame(date: str, primary_key: tuple[str, ...], rows: int = 2) -> pd.DataFrame:
    data = {}
    for column in primary_key:
        if column == "trade_date":
            data[column] = [date] * rows
        elif column == "ts_code":
            data[column] = [f"00000{i + 1}.SZ" for i in range(rows)]
        elif column == "universe":
            data[column] = ["univ_trade_base"] * rows
    data["value"] = list(range(rows))
    return pd.DataFrame(data)


def _fixture(tmp_path: Path):
    lake = tmp_path / "lake"
    source = tmp_path / "source"
    old_raw = lake / "data/raw/a_share/source=zer0share/snapshot=v1"
    old_derived = lake / "data/derived/a_share/universe_v1"
    for _, relative, primary_key, _ in RAW_PARTITIONS:
        path = old_raw / relative / "date=20260810/data.parquet"
        path.parent.mkdir(parents=True)
        _frame("20260810", primary_key).to_parquet(path, index=False)
    for _, _, target in DERIVED_PARTITIONS:
        path = old_derived / target / "date=20260810/data.parquet"
        path.parent.mkdir(parents=True)
        _frame("20260810", ("trade_date", "universe", "ts_code")).to_parquet(path, index=False)
    release = lake / "manifests/releases/a-share-daily-v1/old"
    release.mkdir(parents=True)
    (release / "validation.json").write_text(
        json.dumps({"decision": "accepted", "release_version": "old"}), encoding="utf-8"
    )
    (release / "manifest.json").write_text(
        json.dumps(
            {
                "manifest_type": "a_share_release",
                "release_id": "a-share-daily-v1",
                "release_version": "old",
                "status": "verified",
                "contract_version": "1.0.0",
                "data_version": "zer0share-tacolake-v1@20260810",
                "raw_root": old_raw.relative_to(lake).as_posix(),
                "derived_root": old_derived.relative_to(lake).as_posix(),
                "validation_manifest": (release / "validation.json").relative_to(lake).as_posix(),
            }
        ),
        encoding="utf-8",
    )
    active = release.parent / "active.json"
    active.write_text(
        json.dumps(
            {
                "manifest_type": "active_release_pointer",
                "release_id": "a-share-daily-v1",
                "release_version": "old",
                "manifest": (release / "manifest.json").relative_to(lake).as_posix(),
            }
        ),
        encoding="utf-8",
    )
    for _, relative, primary_key, _allow_empty in RAW_PARTITIONS:
        path = source / relative / "date=20260811/data.parquet"
        path.parent.mkdir(parents=True)
        _frame("20260811", primary_key, rows=2).to_parquet(path, index=False)
    for _, relative, _ in DERIVED_PARTITIONS:
        path = source / relative / "date=20260811/data.parquet"
        path.parent.mkdir(parents=True)
        _frame("20260811", ("trade_date", "universe", "ts_code"), rows=1).to_parquet(path, index=False)
    return lake, source, old_raw


def test_daily_publish_is_immutable_versioned_and_idempotent(tmp_path):
    lake, source, old_raw = _fixture(tmp_path)
    old_file = old_raw / "stock/daily_kline/date=20260810/data.parquet"
    old_hash = old_file.read_bytes()

    preview = inspect_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v2"
    )
    assert preview["status"] == "ready"
    assert preview["would_mutate"] is False
    assert preview["new_partition_files"] == 12

    result = publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v2"
    )

    assert result["status"] == "published"
    release = resolve_release(lake)
    assert release.release_version == "20260811-v2"
    assert release.data_version.endswith("@20260811")
    assert (release.raw_root / "stock/daily_kline/date=20260811/data.parquet").is_file()
    assert old_file.read_bytes() == old_hash
    assert os.path.samefile(
        old_file, release.raw_root / "stock/daily_kline/date=20260810/data.parquet"
    )
    assert publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v2"
    )["status"] == "reused"


def test_daily_publish_rejects_schema_or_existing_unmanaged_target(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    bad = source / "stock/daily_kline/date=20260811/data.parquet"
    pd.DataFrame({"trade_date": ["20260811"]}).to_parquet(bad, index=False)
    with pytest.raises(DailyPublishError, match="primary key"):
        publish_daily_tacolake_release(
            lake, source, "20260811", release_version="bad-v1"
        )

    target = lake / "data/raw/a_share/source=zer0share/snapshot=conflict-v1"
    target.mkdir(parents=True)
    with pytest.raises(DailyPublishError, match="target already exists"):
        publish_daily_tacolake_release(
            lake, source, "20260811", release_version="conflict-v1"
        )
