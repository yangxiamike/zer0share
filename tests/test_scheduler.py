from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


VALID_CONFIG = """
[tushare]
token = "test"

[paths]
data_dir = "data"
db_path = "db/meta.duckdb"
log_path = "logs/pipeline.log"

[scheduler]
trade_cal   = "09:00"
basic       = "09:10"
daily_kline = "16:30"
adj_factor  = "16:35"
build_universe = "19:30"

[notifier]
wecom_webhook_url = "https://example.com"
enabled = false
"""


def test_start_scheduler_registers_all_configured_jobs(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")

    registered_jobs = []

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs.append(id)

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))

    assert set(registered_jobs) == {
        "trade_cal",
        "basic",
        "daily_kline",
        "adj_factor",
        "build_universe",
    }
    assert len(registered_jobs) == 5


def test_start_scheduler_uses_correct_cron_times(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")

    job_cron_map = {}
    last_cron_kwargs = {}

    def fake_cron_trigger(**kwargs):
        last_cron_kwargs.update(kwargs)
        return MagicMock()

    def fake_add_job(func, trigger, id=None, **kwargs):
        job_cron_map[id] = dict(last_cron_kwargs)
        last_cron_kwargs.clear()

    with (
        patch("tushare.pro_api"),
        patch("zer0share.scheduler.CronTrigger", side_effect=fake_cron_trigger),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))

    assert job_cron_map["trade_cal"] == {"hour": 9, "minute": 0}
    assert job_cron_map["basic"] == {"hour": 9, "minute": 10}
    assert job_cron_map["daily_kline"] == {"hour": 16, "minute": 30}
    assert job_cron_map["adj_factor"] == {"hour": 16, "minute": 35}
    assert job_cron_map["build_universe"] == {"hour": 19, "minute": 30}


def test_start_scheduler_prevents_overlapping_job_instances(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")
    job_options = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        job_options[id] = kwargs

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
    ):
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))

    assert all(options["max_instances"] == 1 for options in job_options.values())
    assert all(options["coalesce"] is True for options in job_options.values())
    assert all(options["misfire_grace_time"] == 3600 for options in job_options.values())


def test_start_scheduler_builds_pipeline_lazily_per_job(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")

    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
        patch("zer0share.scheduler.append_update_log"),
    ):
        mock_pipeline = mock_pipeline_cls.return_value
        mock_pipeline.__enter__ = lambda s: s
        mock_pipeline.__exit__ = MagicMock(return_value=False)
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        assert mock_pipeline_cls.call_count == 0

        registered_jobs["daily_kline"]()

    mock_pipeline_cls.assert_called_once()
    mock_pipeline.run.assert_called_once_with("daily_kline")
    mock_pipeline.__exit__.assert_called_once()


def test_start_scheduler_runs_build_universe_job_with_data_dir_and_logs(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")

    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
        patch("zer0share.scheduler.build_universes_range") as mock_build_range,
        patch("zer0share.scheduler.append_update_log") as mock_append_log,
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        mock_build_range.return_value = {"built_days": 3, "end_date": "20260706"}
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        registered_jobs["build_universe"]()

    mock_build_range.assert_called_once_with(Path("data"))
    mock_pipeline_cls.return_value.run.assert_not_called()
    assert mock_append_log.call_count == 1
    args = mock_append_log.call_args.args
    assert args[0] == Path("logs")
    assert args[1] == "build_universe"
    assert args[2] == "success"
    assert args[5] == {"built_days": 3, "end_date": "20260706"}


def test_scheduled_job_logs_failed_pipeline_task(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")

    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
        patch("zer0share.scheduler.append_update_log") as mock_append_log,
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        mock_pipeline_cls.return_value.run.side_effect = RuntimeError("boom")
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        with pytest.raises(RuntimeError, match="boom"):
            registered_jobs["daily_kline"]()

    args = mock_append_log.call_args.args
    assert args[0] == Path("logs")
    assert args[1] == "daily_kline"
    assert args[2] == "failed"
    assert args[5] == {"error": "boom"}
    mock_pipeline_cls.return_value.__exit__.assert_called_once()


def test_build_universe_failure_is_logged_and_reraised(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")
    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch(
            "zer0share.scheduler.build_universes_range",
            side_effect=RuntimeError("universe failed"),
        ),
        patch("zer0share.scheduler.append_update_log") as mock_append_log,
    ):
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        with pytest.raises(RuntimeError, match="universe failed"):
            registered_jobs["build_universe"]()

    assert mock_append_log.call_args.args[1:3] == ("build_universe", "failed")


def test_update_log_failure_does_not_mask_original_job_failure(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")
    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
        patch(
            "zer0share.scheduler.append_update_log",
            side_effect=OSError("log unavailable"),
        ),
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        mock_pipeline_cls.return_value.run.side_effect = RuntimeError("job failed")
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        with pytest.raises(RuntimeError, match="job failed"):
            registered_jobs["daily_kline"]()


def test_update_log_failure_does_not_change_successful_job_outcome(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_CONFIG, encoding="utf-8")
    registered_jobs = {}

    def fake_add_job(func, trigger, id=None, **kwargs):
        registered_jobs[id] = func

    with (
        patch("tushare.pro_api"),
        patch("apscheduler.schedulers.blocking.BlockingScheduler.start"),
        patch(
            "apscheduler.schedulers.blocking.BlockingScheduler.add_job",
            side_effect=fake_add_job,
        ),
        patch("zer0share.scheduler.Pipeline") as mock_pipeline_cls,
        patch(
            "zer0share.scheduler.append_update_log",
            side_effect=OSError("log unavailable"),
        ),
    ):
        mock_pipeline_cls.return_value.__enter__ = lambda s: s
        mock_pipeline_cls.return_value.__exit__ = MagicMock(return_value=False)
        from zer0share.scheduler import start_scheduler

        start_scheduler(str(cfg_file))
        registered_jobs["daily_kline"]()

    mock_pipeline_cls.return_value.run.assert_called_once_with("daily_kline")
