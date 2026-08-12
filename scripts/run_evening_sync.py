from __future__ import annotations

import argparse
import ctypes
import json
import logging
import os
import subprocess
import sys
import time
from ctypes import wintypes
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
MAIN_PATH = REPO_ROOT / "main.py"
TACOLAKE_PUBLISH_PATH = REPO_ROOT / "scripts" / "run_daily_tacolake_publish.py"
RUNNER_LOG = REPO_ROOT / "logs" / "evening-sync-runner.log"
VENV_DIR = REPO_ROOT / ".venv"
SITE_PACKAGES = VENV_DIR / "Lib" / "site-packages"
BACKGROUND_PYTHONW = Path(sys.base_prefix) / "pythonw.exe"


@dataclass(frozen=True)
class EveningJob:
    name: str
    time: str
    arguments: tuple[str, ...]
    max_attempts: int = 1
    retry_delay_seconds: int = 0


JOBS = (
    EveningJob("trade_cal", "18:00", ("sync", "--table", "trade_cal")),
    EveningJob("basic", "18:10", ("sync", "--table", "basic")),
    EveningJob("daily_kline", "18:20", ("sync", "--table", "daily_kline")),
    EveningJob("daily_basic", "18:30", ("sync", "--table", "daily_basic")),
    EveningJob("stk_limit", "18:40", ("sync", "--table", "stk_limit")),
    EveningJob("adj_factor", "18:50", ("sync", "--table", "adj_factor")),
    EveningJob("stock_st", "19:00", ("sync", "--table", "stock_st")),
    EveningJob("suspend_d", "19:10", ("sync", "--table", "suspend_d")),
    EveningJob(
        "index_weight",
        "19:20",
        ("sync", "--table", "index_weight"),
        max_attempts=2,
        retry_delay_seconds=65,
    ),
    EveningJob("build_universe", "19:30", ("build-universe",)),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the existing zer0share evening sync chain once."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate paths and print the schedule without waiting or syncing.",
    )
    parser.add_argument(
        "--test-popup",
        action="store_true",
        help="Show a short completion-popup test without syncing.",
    )
    parser.add_argument(
        "--probe-status",
        action="store_true",
        help="Run the read-only status command through the background runtime.",
    )
    parser.add_argument(
        "--publish-tacolake",
        action="store_true",
        help="After every existing job succeeds, publish the verified day to tacolake.",
    )
    parser.add_argument(
        "--tacolake-root",
        type=Path,
        help="Required with --publish-tacolake; the authoritative lake root.",
    )
    parser.add_argument(
        "--popup-result",
        choices=("success", "failure"),
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--popup-message",
        help=argparse.SUPPRESS,
    )
    return parser.parse_args()


def configure_logging() -> logging.Logger:
    RUNNER_LOG.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("zer0share-evening-sync")
    logger.setLevel(logging.INFO)
    handler = logging.FileHandler(RUNNER_LOG, encoding="utf-8")
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s.%(msecs)03d %(levelname)s %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    logger.addHandler(handler)
    return logger


def scheduled_at_today(time_text: str) -> datetime:
    hour, minute = (int(part) for part in time_text.split(":"))
    now = datetime.now().astimezone()
    return now.replace(hour=hour, minute=minute, second=0, microsecond=0)


def show_completion_popup(
    *,
    success: bool,
    message: str,
) -> None:
    user32 = ctypes.WinDLL("user32", use_last_error=True)
    message_box = user32.MessageBoxW
    message_box.argtypes = (
        wintypes.HWND,
        wintypes.LPCWSTR,
        wintypes.LPCWSTR,
        wintypes.UINT,
    )
    message_box.restype = ctypes.c_int

    mb_icon = 0x00000040 if success else 0x00000010
    mb_set_foreground = 0x00010000
    mb_topmost = 0x00040000
    title = "zer0share 同步完成" if success else "zer0share 同步失败"
    message_box(
        None,
        message,
        title,
        mb_icon | mb_set_foreground | mb_topmost,
    )


def launch_completion_popup(*, success: bool, message: str) -> None:
    if not BACKGROUND_PYTHONW.is_file():
        raise FileNotFoundError(
            f"background pythonw executable not found: {BACKGROUND_PYTHONW}"
        )
    subprocess.Popen(
        [
            str(BACKGROUND_PYTHONW),
            str(Path(__file__).resolve()),
            "--popup-result",
            "success" if success else "failure",
            "--popup-message",
            message,
        ],
        cwd=REPO_ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        creationflags=(
            subprocess.CREATE_NO_WINDOW
            | subprocess.CREATE_NEW_PROCESS_GROUP
            | subprocess.DETACHED_PROCESS
        ),
    )


def child_environment() -> dict[str, str]:
    environment = os.environ.copy()
    environment["VIRTUAL_ENV"] = str(VENV_DIR)
    environment["PATH"] = (
        f"{VENV_DIR / 'Scripts'}{os.pathsep}{environment.get('PATH', '')}"
    )
    python_path = [str(SITE_PACKAGES), str(REPO_ROOT)]
    if environment.get("PYTHONPATH"):
        python_path.append(environment["PYTHONPATH"])
    environment["PYTHONPATH"] = os.pathsep.join(python_path)
    return environment


def run_job(job: EveningJob, logger: logging.Logger) -> int:
    command = [sys.executable, str(MAIN_PATH), *job.arguments]
    for attempt in range(1, job.max_attempts + 1):
        logger.info("%s started (attempt %s/%s)", job.name, attempt, job.max_attempts)
        with RUNNER_LOG.open("a", encoding="utf-8") as output:
            result = subprocess.run(
                command,
                cwd=REPO_ROOT,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                env=child_environment(),
                creationflags=subprocess.CREATE_NO_WINDOW,
                check=False,
            )
        if result.returncode == 0:
            logger.info("%s completed", job.name)
            return 0
        logger.error(
            "%s failed with exit code %s (attempt %s/%s)",
            job.name,
            result.returncode,
            attempt,
            job.max_attempts,
        )
        if attempt < job.max_attempts:
            logger.info(
                "%s retrying in %s seconds",
                job.name,
                job.retry_delay_seconds,
            )
            time.sleep(job.retry_delay_seconds)
    return result.returncode


def run_tacolake_publish(lake_root: Path, logger: logging.Logger) -> int:
    if not TACOLAKE_PUBLISH_PATH.is_file():
        raise FileNotFoundError(f"tacolake daily publisher not found: {TACOLAKE_PUBLISH_PATH}")
    command = [
        sys.executable,
        str(TACOLAKE_PUBLISH_PATH),
        "--lake-root",
        str(lake_root.resolve()),
        "--source-root",
        str((REPO_ROOT / "data").resolve()),
        "--execute",
    ]
    logger.info("tacolake_release started")
    with RUNNER_LOG.open("a", encoding="utf-8") as output:
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=child_environment(),
            creationflags=subprocess.CREATE_NO_WINDOW,
            check=False,
        )
    if result.returncode == 0:
        logger.info("tacolake_release completed")
    else:
        logger.error("tacolake_release failed with exit code %s", result.returncode)
    return result.returncode


def main() -> int:
    args = parse_args()
    if args.publish_tacolake and args.tacolake_root is None:
        raise ValueError("--publish-tacolake requires --tacolake-root")
    if args.popup_result:
        show_completion_popup(
            success=args.popup_result == "success",
            message=args.popup_message or "同步任务已结束。",
        )
        return 0

    if not MAIN_PATH.is_file():
        raise FileNotFoundError(f"zer0share entrypoint not found: {MAIN_PATH}")

    if args.dry_run:
        print(
            json.dumps(
                {
                    "repository": str(REPO_ROOT),
                    "executable": sys.executable,
                    "virtual_environment": str(VENV_DIR),
                    "site_packages": str(SITE_PACKAGES),
                    "runner_log": str(RUNNER_LOG),
                    "tacolake_publish": {
                        "enabled": args.publish_tacolake,
                        "lake_root": (
                            str(args.tacolake_root.resolve())
                            if args.tacolake_root
                            else None
                        ),
                    },
                    "jobs": [
                        {
                            "name": job.name,
                            "time": job.time,
                            "arguments": list(job.arguments),
                            "max_attempts": job.max_attempts,
                            "retry_delay_seconds": job.retry_delay_seconds,
                        }
                        for job in JOBS
                    ],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if args.test_popup:
        launch_completion_popup(
            success=True,
            message="弹窗反馈测试成功。\n\n正式同步结束后会在这里显示结果。",
        )
        return 0

    logger = configure_logging()
    if args.probe_status:
        return run_job(
            EveningJob("status_probe", "00:00", ("status",)),
            logger,
        )

    logger.info("evening sync started")
    failures: list[str] = []

    for job in JOBS:
        remaining_seconds = (
            scheduled_at_today(job.time) - datetime.now().astimezone()
        ).total_seconds()
        if remaining_seconds > 0:
            logger.info("%s waiting until %s", job.name, job.time)
            time.sleep(remaining_seconds)
        try:
            if run_job(job, logger) != 0:
                failures.append(job.name)
        except Exception:
            failures.append(job.name)
            logger.exception("%s failed unexpectedly", job.name)

    if not failures and args.publish_tacolake:
        try:
            if run_tacolake_publish(args.tacolake_root, logger) != 0:
                failures.append("tacolake_release")
        except Exception:
            failures.append("tacolake_release")
            logger.exception("tacolake_release failed unexpectedly")

    if failures:
        logger.error(
            "evening sync finished with failures: %s", ", ".join(failures)
        )
        launch_completion_popup(
            success=False,
            message=(
                "晚间同步已结束，但有任务失败：\n\n"
                f"{', '.join(failures)}\n\n"
                f"请查看日志：{RUNNER_LOG}"
            ),
        )
        return 1

    logger.info("evening sync completed successfully")
    launch_completion_popup(
        success=True,
        message=(
            f"晚间同步已全部完成。\n\n"
            f"{len(JOBS) + int(args.publish_tacolake)} 项任务全部成功。\n"
            f"完成时间：{datetime.now().astimezone():%Y-%m-%d %H:%M:%S}"
        ),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
