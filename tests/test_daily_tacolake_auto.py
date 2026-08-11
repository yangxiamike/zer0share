import json
from types import SimpleNamespace

import pytest

import zer0share.daily_tacolake_auto as module
from zer0share.daily_tacolake_publish import DailyPublishError
from tests.test_daily_tacolake_publish import _fixture


class Release:
    release_version = "old-v1"
    data_version = "zer0share-tacolake-v1@20260810"


def test_next_release_version_avoids_governed_operational_and_data_targets(tmp_path):
    (tmp_path / "manifests/releases/a-share-daily-v1/20260811-v1").mkdir(parents=True)
    (tmp_path / "data/releases/a-share-daily-v1/20260811-v2").mkdir(parents=True)
    (tmp_path / "data/raw/a_share/source=zer0share/snapshot=20260811-v3").mkdir(parents=True)
    assert module.next_release_version(tmp_path, "20260811") == "20260811-v4"


def test_auto_publish_skips_non_trade_and_current_day(tmp_path, monkeypatch):
    assert module.run_automatic_daily_publish(
        tmp_path, tmp_path, "20260811", is_trade_day=lambda _: False
    )["status"] == "skipped_non_trading_day"
    monkeypatch.setattr(module, "resolve_release", lambda *_args, **_kwargs: Release())
    monkeypatch.setattr(
        module,
        "inspect_existing_daily_tacolake_release",
        lambda *_args, **_kwargs: {"active_pointer_exact": True},
    )
    monkeypatch.setattr(
        module,
        "inspect_daily_publish_residue",
        lambda *_args, **_kwargs: {"automatic_deletion": False},
    )
    current = module.run_automatic_daily_publish(
        tmp_path, tmp_path, "20260810", is_trade_day=lambda _: True
    )
    assert current["status"] == "already_current"
    assert current["would_mutate"] is False


def test_auto_publish_fails_if_active_is_from_future(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "resolve_release", lambda *_args, **_kwargs: Release())
    with pytest.raises(RuntimeError, match="newer"):
        module.run_automatic_daily_publish(
            tmp_path, tmp_path, "20260809", is_trade_day=lambda _: True
        )


def test_auto_publish_reports_orphan_and_chooses_new_version(tmp_path):
    lake, source, _ = _fixture(tmp_path)
    with pytest.raises(Exception, match="after release rename"):
        module.publish_daily_tacolake_release(
            lake,
            source,
            "20260811",
            release_version="20260811-v1",
            failure_injection="after_release_rename",
        )

    result = module.run_automatic_daily_publish(
        lake,
        source,
        "20260811",
        is_trade_day=lambda _: True,
        execute=True,
    )
    assert result["status"] == "published"
    assert result["release_version"] == "20260811-v2"
    occupied = result["recovery_diagnostics"]["occupied_versions"]
    assert occupied[0]["release_version"] == "20260811-v1"
    assert occupied[0]["classification"] == "complete_inactive_orphan"
    assert (lake / "data/releases/a-share-daily-v1/20260811-v1").is_dir()


def test_residue_inventory_preserves_staging(tmp_path):
    lake, _source, _ = _fixture(tmp_path)
    staging = lake / "data/raw/a_share/source=zer0share/.staging-20260811-manual"
    staging.mkdir(parents=True)
    result = module.inspect_daily_publish_residue(lake, "20260811")
    assert result["automatic_deletion"] is False
    assert result["staging"][0]["classification"] == "staging_residue"
    assert staging.is_dir()


def test_residue_inventory_rejects_quality_path_outside_lake(tmp_path, monkeypatch):
    version = "20260811-v1"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text('{"quality_summary": "../outside.json"}', encoding="utf-8")
    (tmp_path / f"data/releases/a-share-daily-v1/{version}").mkdir(parents=True)

    def fake_resolve(_lake, *, release_id, release_version=None):
        if release_version is None:
            raise FileNotFoundError("no active release")
        return SimpleNamespace(manifest_path=manifest_path)

    monkeypatch.setattr(module, "resolve_release", fake_resolve)
    result = module.inspect_daily_publish_residue(tmp_path, "20260811")
    occupied = result["occupied_versions"][0]
    assert occupied["classification"] == "partial_orphan"
    assert "escapes tacolake root" in occupied["validation_error"]


@pytest.mark.parametrize("quality_failure", ["failed", "missing", "invalid_json"])
def test_auto_same_day_fails_closed_on_invalid_quality(tmp_path, quality_failure):
    lake, source, _ = _fixture(tmp_path)
    module.publish_daily_tacolake_release(
        lake, source, "20260811", release_version="20260811-v1"
    )
    quality_path = lake / "data/releases/a-share-daily-v1/20260811-v1/quality_summary.json"
    if quality_failure == "failed":
        quality = json.loads(quality_path.read_text(encoding="utf-8"))
        quality["status"] = "failed"
        quality["failed_gates"] = 1
        quality_path.write_text(json.dumps(quality), encoding="utf-8")
    elif quality_failure == "missing":
        quality_path.unlink()
    else:
        quality_path.write_text("{", encoding="utf-8")

    with pytest.raises(DailyPublishError):
        module.run_automatic_daily_publish(
            lake, source, "20260811", is_trade_day=lambda _: True
        )


@pytest.mark.parametrize("release_id", ["..", "../escape", "a/b", "C:\\escape"])
def test_release_id_path_traversal_is_rejected(tmp_path, release_id):
    with pytest.raises(ValueError, match="invalid release_id"):
        module.next_release_version(tmp_path, "20260811", release_id=release_id)
