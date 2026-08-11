from collections import Counter

import pytest

from zer0share.daily_release import (
    DailyAdapters,
    DailyReleaseOrchestrator,
    DailyRunAuthorization,
)


def _adapters(calls, *, gate="accepted", fail_sync=False):
    def record(name, result):
        def callback(*args):
            calls[name] += 1
            if name == "sync" and fail_sync:
                raise ConnectionError("offline")
            return result
        return callback

    return DailyAdapters(
        is_trade_day=record("calendar", True),
        discover_gaps=record("gaps", [{"dataset_id": "daily", "date": "20260811"}]),
        sync_missing=record("sync", {"fetched": 1, "overwrite": False}),
        ingest_raw=record("ingest", {"raw_files": 1}),
        validate_release=record("gate", {"decision": gate}),
        publish_release=record("publish", {"release_version": "v1"}),
        refresh_universes=record("universe", {"memberships": 2}),
        verify_api=record("api", {"visible": True}),
        notify=lambda payload: calls.update(["notify"]),
    )


def _authorized():
    return DailyRunAuthorization(True, True, True)


def test_dry_run_only_calls_read_only_checks(tmp_path):
    calls = Counter()
    runner = DailyReleaseOrchestrator(tmp_path, _adapters(calls))

    result = runner.run("20260811")

    assert result["mode"] == "dry_run"
    assert result["would_mutate"] is False
    assert calls == Counter({"calendar": 1, "gaps": 1})
    assert list(tmp_path.iterdir()) == []


def test_execute_requires_all_acceptance_flags(tmp_path):
    runner = DailyReleaseOrchestrator(tmp_path, _adapters(Counter()))

    with pytest.raises(PermissionError, match="explicit schedule-switch"):
        runner.run("20260811", execute=True)


def test_execute_is_checkpointed_and_idempotent(tmp_path):
    calls = Counter()
    runner = DailyReleaseOrchestrator(tmp_path, _adapters(calls), _authorized())

    first = runner.run("20260811", execute=True)
    second = runner.run("20260811", execute=True)

    assert first["status"] == second["status"] == "completed"
    for name in ("calendar", "gaps", "sync", "ingest", "gate", "publish", "universe", "api", "notify"):
        assert calls[name] == 1
    assert (tmp_path / "a-share-daily-20260811" / "99-complete.json").is_file()


def test_quality_rejection_never_publishes(tmp_path):
    calls = Counter()
    runner = DailyReleaseOrchestrator(
        tmp_path, _adapters(calls, gate="rejected"), _authorized()
    )

    with pytest.raises(RuntimeError, match="quality gate rejected"):
        runner.run("20260811", execute=True)

    assert calls["publish"] == 0
    assert calls["universe"] == 0
    assert calls["api"] == 0
    assert (tmp_path / "a-share-daily-20260811" / "98-failure.json").is_file()


def test_offline_sync_stops_before_ingest_and_publish(tmp_path):
    calls = Counter()
    runner = DailyReleaseOrchestrator(
        tmp_path, _adapters(calls, fail_sync=True), _authorized()
    )

    with pytest.raises(ConnectionError, match="offline"):
        runner.run("20260811", execute=True)

    assert calls["ingest"] == calls["publish"] == 0
