import json
import os
import shutil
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
from zer0share.stock_status_daily_proof import (
    write_normal_sync_stock_st_daily_proof,
    write_post_sync_recovery_stock_st_daily_proof,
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
    reference_frames = {
        "stock/basic/data.parquet": pd.DataFrame({"ts_code": ["000001.SZ"], "name": ["old"]}),
        "stock/trade_cal/exchange=SSE/data.parquet": pd.DataFrame(
            {"exchange": ["SSE"], "cal_date": ["20260810"], "is_open": [True]}
        ),
        "stock/stock_status_vendor/year=2026/data.parquet": pd.DataFrame(
            {"trade_date": ["20260807"], "ts_code": ["000001.SZ"], "is_st": [False]}
        ),
        "stock/industry/sw_classify/data.parquet": pd.DataFrame(
            {"industry_code": ["801010.SI"], "industry_name": ["农林牧渔"]}
        ),
        "stock/industry/sw_member/data.parquet": pd.DataFrame(
            {"ts_code": ["000001.SZ"], "l1_code": ["801010.SI"]}
        ),
        "index/index_weight/index_code=000300.SH/date=20260810/data.parquet": pd.DataFrame(
            {"index_code": ["000300.SH"], "trade_date": ["20260810"], "con_code": ["000001.SZ"], "weight": [1.0]}
        ),
    }
    for exchange in ("SZSE", "CFFEX", "DCE", "SHFE", "CZCE", "INE", "GFEX"):
        reference_frames[f"stock/trade_cal/exchange={exchange}/data.parquet"] = (
            pd.DataFrame(
                {"exchange": [exchange], "cal_date": ["20260810"], "is_open": [True]}
            )
        )
    for relative, frame in reference_frames.items():
        path = old_raw / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)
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
    for relative, frame in reference_frames.items():
        if relative.startswith("stock/stock_status_vendor/"):
            continue
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        current = frame.copy()
        if relative == "stock/basic/data.parquet":
            current.loc[0, "name"] = "new"
        elif relative.startswith("stock/trade_cal/"):
            exchange = Path(relative).parent.name.removeprefix("exchange=")
            current = pd.concat(
                [
                    current,
                    pd.DataFrame(
                        {
                            "exchange": [exchange],
                            "cal_date": ["20260811"],
                            "is_open": [True],
                        }
                    ),
                ],
                ignore_index=True,
            )
        current.to_parquet(path, index=False)
    new_weight = source / "index/index_weight/index_code=000300.SH/date=20260811/data.parquet"
    new_weight.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {"index_code": ["000300.SH"], "trade_date": ["20260811"], "con_code": ["000001.SZ"], "weight": [1.1]}
    ).to_parquet(new_weight, index=False)
    write_normal_sync_stock_st_daily_proof(source, "20260811")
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
    assert preview["new_governance_files"] == 1
    assert len(preview["datasets"]) == 18
    refresh = {item["dataset_id"]: item["refresh_status"] for item in preview["datasets"]}
    assert refresh["stock_basic"] == "refreshed"
    assert refresh["stock_trade_cal"] == "refreshed"
    assert refresh["index_index_weight"] == "refreshed"
    assert refresh["stock_industry_sw_classify"] == "inherited"
    assert refresh["stock_stock_status_vendor"] == "inherited"

    result = publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v2"
    )

    assert result["status"] == "published"
    release = resolve_release(lake)
    assert release.release_version == "20260811-v2"
    assert release.data_version.endswith("@20260811")
    assert (release.raw_root / "stock/daily_kline/date=20260811/data.parquet").is_file()
    assert (release.raw_root / "stock/stock_status_daily_proofs/date=20260811/proof.json").is_file()
    assert pd.read_parquet(release.raw_root / "stock/basic/data.parquet").iloc[0]["name"] == "new"
    assert pd.read_parquet(old_raw / "stock/basic/data.parquet").iloc[0]["name"] == "old"
    assert (release.raw_root / "index/index_weight/index_code=000300.SH/date=20260811/data.parquet").is_file()
    assert os.path.samefile(
        old_raw / "stock/industry/sw_classify/data.parquet",
        release.raw_root / "stock/industry/sw_classify/data.parquet",
    )
    assert old_file.read_bytes() == old_hash
    assert os.path.samefile(
        old_file, release.raw_root / "stock/daily_kline/date=20260810/data.parquet"
    )
    assert publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v2"
    )["status"] == "reused"


def test_trade_cal_requires_all_eight_governed_exchanges(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    missing = source / "stock/trade_cal/exchange=GFEX/data.parquet"
    missing.unlink()

    with pytest.raises(DailyPublishError, match="exactly the 8 governed exchanges"):
        inspect_daily_tacolake_release(
            lake, source, "20260811", release_version="missing-calendar-v1"
        )


@pytest.mark.parametrize("release_id", ["..", "../escape", "a/b", "C:\\escape"])
def test_publish_rejects_release_id_path_traversal(tmp_path, release_id):
    lake, source, _ = _fixture(tmp_path)
    with pytest.raises(ValueError, match="invalid release_id"):
        inspect_daily_tacolake_release(
            lake,
            source,
            "20260811",
            release_version="safe-v1",
            release_id=release_id,
        )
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


def test_daily_publish_requires_untampered_stock_st_daily_proof(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    proof = source / "stock/stock_status_daily_proofs/date=20260811/proof.json"
    proof.unlink()
    with pytest.raises(FileNotFoundError, match="daily proof missing"):
        inspect_daily_tacolake_release(
            lake, source, "20260811", release_version="missing-proof-v1"
        )

    lake, source, _ = _fixture(tmp_path / "tampered")
    partition = source / "stock/stock_st/date=20260811/data.parquet"
    frame = pd.read_parquet(partition)
    frame.loc[0, "ts_code"] = "600000.SH"
    frame.to_parquet(partition, index=False)
    with pytest.raises(ValueError, match="file_sha256 mismatch"):
        inspect_daily_tacolake_release(
            lake, source, "20260811", release_version="tampered-proof-v1"
        )


def test_daily_publish_imports_verified_backlog_proofs_without_rewriting_parent(tmp_path):
    lake, source, old_raw = _fixture(tmp_path)
    for relative in (
        "stock/daily_kline/date=20260810/data.parquet",
        "stock/stock_st/date=20260810/data.parquet",
    ):
        target = source / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(old_raw / relative, target)
    write_post_sync_recovery_stock_st_daily_proof(
        source, "20260810", sync_frontier="20260811"
    )

    result = publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v1"
    )
    release = resolve_release(lake)
    assert result["evidence"]["new_governance_files"] == 2
    assert (
        release.raw_root
        / "stock/stock_status_daily_proofs/date=20260810/proof.json"
    ).is_file()
    assert not (
        old_raw / "stock/stock_status_daily_proofs/date=20260810/proof.json"
    ).exists()


def test_index_weight_existing_physical_partition_cannot_drift(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    path = source / "index/index_weight/index_code=000300.SH/date=20260810/data.parquet"
    frame = pd.read_parquet(path)
    frame.loc[0, "weight"] = 99.0
    frame.to_parquet(path, index=False)
    with pytest.raises(DailyPublishError, match="physical partition drifted"):
        inspect_daily_tacolake_release(
            lake, source, "20260811", release_version="weight-drift-v1"
        )


def test_complete_release_recovers_active_pointer_after_injected_failure(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    with pytest.raises(DailyPublishError, match="after release rename"):
        publish_daily_tacolake_release(
            lake,
            source,
            "20260811",
            release_version="20260811-v1",
            failure_injection="after_release_rename",
        )
    assert resolve_release(lake).release_version == "old"
    assert (lake / "data/releases/a-share-daily-v1/20260811-v1/manifest.json").is_file()

    recovered = publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v1"
    )
    assert recovered["status"] == "recovered_active"
    assert resolve_release(lake).release_version == "20260811-v1"


def test_existing_release_with_failed_quality_is_never_reused(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    with pytest.raises(DailyPublishError, match="after release rename"):
        publish_daily_tacolake_release(
            lake,
            source,
            "20260811",
            release_version="20260811-v1",
            failure_injection="after_release_rename",
        )
    quality_path = lake / "data/releases/a-share-daily-v1/20260811-v1/quality_summary.json"
    quality = json.loads(quality_path.read_text(encoding="utf-8"))
    quality["status"] = "failed"
    quality["failed_gates"] = 1
    quality_path.write_text(json.dumps(quality), encoding="utf-8")

    with pytest.raises(DailyPublishError, match="not reusable"):
        publish_daily_tacolake_release(
            lake, source, "20260811", release_version="20260811-v1"
        )
    assert resolve_release(lake).release_version == "old"
