from datetime import datetime
from pathlib import Path

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from zer0share.config import Config, load_config
from zer0share.fetcher import TushareFetcher
from zer0share.logging import init_logger
from zer0share.notifier import Notifier
from zer0share.pipeline import Pipeline
from zer0share.universe import build_universes_range
from zer0share.update_log import append_update_log

BUILD_UNIVERSE_JOB = "build_universe"


def start_scheduler(config_path: str = "config/settings.toml") -> None:
    cfg = load_config(Path(config_path))
    init_logger(cfg.log_path)

    fetcher = TushareFetcher(cfg.tushare_token)
    notifier = Notifier(cfg.wecom_webhook_url, cfg.notifier_enabled)

    scheduler = BlockingScheduler()
    for table_name, time_str in cfg.schedule.items():
        hour, minute = (int(x) for x in time_str.split(":"))
        scheduler.add_job(
            _scheduled_job(table_name, cfg, fetcher, notifier, cfg.data_dir, cfg.log_path.parent),
            CronTrigger(hour=hour, minute=minute),
            id=table_name,
            coalesce=True,
            max_instances=1,
            misfire_grace_time=3600,
        )
    logger.info(f"scheduler started: {len(cfg.schedule)} jobs registered")
    scheduler.start()


def _scheduled_job(
    table_name: str,
    cfg: Config,
    fetcher: TushareFetcher,
    notifier: Notifier,
    data_dir: Path,
    log_dir: Path,
):
    def run() -> None:
        started_at = datetime.now().astimezone()
        try:
            details = _run_job(table_name, cfg, fetcher, notifier, data_dir)
        except Exception as exc:
            finished_at = datetime.now().astimezone()
            _safe_append_update_log(
                log_dir,
                table_name,
                "failed",
                started_at,
                finished_at,
                {"error": str(exc)},
            )
            raise

        finished_at = datetime.now().astimezone()
        _safe_append_update_log(
            log_dir,
            table_name,
            "success",
            started_at,
            finished_at,
            details,
        )

    return run


def _safe_append_update_log(
    log_dir: Path,
    task_name: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    details: dict | None,
) -> None:
    """Best-effort reporting that never changes the underlying job outcome."""
    try:
        append_update_log(
            log_dir,
            task_name,
            status,
            started_at,
            finished_at,
            details,
        )
    except Exception:
        logger.exception(f"failed to append update log for {task_name}")


def _run_job(
    table_name: str,
    cfg: Config,
    fetcher: TushareFetcher,
    notifier: Notifier,
    data_dir: Path,
) -> dict | None:
    if table_name == BUILD_UNIVERSE_JOB:
        return build_universes_range(data_dir)

    with Pipeline(cfg, fetcher, notifier) as pipeline:
        pipeline.run(table_name)
    return None
