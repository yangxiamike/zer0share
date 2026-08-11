from pathlib import Path

import pytest

import zer0share.daily_tacolake_auto as module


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
