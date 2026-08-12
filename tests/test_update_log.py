import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path


CN_TZ = timezone(timedelta(hours=8))


def test_append_update_log_writes_jsonl(tmp_path):
    from zer0share.update_log import append_update_log, update_log_path

    started_at = datetime(2026, 7, 7, 19, 10, tzinfo=timezone.utc)
    finished_at = datetime(2026, 7, 7, 19, 12, 30, tzinfo=timezone.utc)

    written_path = append_update_log(
        tmp_path,
        "build_universe",
        "success",
        started_at,
        finished_at,
        {
            "start_date": date(2026, 6, 17),
            "end_date": date(2026, 7, 6),
            "counts": {"built_days": 14},
            "data_dir": Path("data"),
        },
    )

    assert written_path == update_log_path(tmp_path)
    lines = written_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1

    payload = json.loads(lines[0])
    assert payload["task_name"] == "build_universe"
    assert payload["status"] == "success"
    assert payload["started_at"] == "2026-07-07T19:10:00+00:00"
    assert payload["finished_at"] == "2026-07-07T19:12:30+00:00"
    assert payload["duration_seconds"] == 150.0
    assert payload["details"] == {
        "start_date": "2026-06-17",
        "end_date": "2026-07-06",
        "counts": {"built_days": 14},
        "data_dir": "data",
    }


def test_append_update_log_writes_human_readable_chinese_summary(tmp_path):
    from zer0share.update_log import append_update_log, update_log_human_path

    started_at = datetime(2026, 7, 7, 18, 20, tzinfo=CN_TZ)
    finished_at = datetime(2026, 7, 7, 18, 20, 45, tzinfo=CN_TZ)

    append_update_log(
        tmp_path,
        "daily_kline",
        "success",
        started_at,
        finished_at,
        {"end_date": "20260706"},
    )

    text = update_log_human_path(tmp_path).read_text(encoding="utf-8")
    assert "## 2026-07-07" in text
    assert "日线行情" in text
    assert "成功" in text
    assert "更新到 20260706" in text
    assert "耗时 45秒" in text


def test_append_update_log_skips_admin_entries_in_human_log(tmp_path):
    from zer0share.update_log import append_update_log, update_log_human_path

    started_at = datetime(2026, 7, 7, 18, 0, tzinfo=CN_TZ)
    finished_at = datetime(2026, 7, 7, 18, 0, 1, tzinfo=CN_TZ)

    append_update_log(
        tmp_path,
        "scheduler_started",
        "success",
        started_at,
        finished_at,
        {"pid": 1234},
    )

    human_path = update_log_human_path(tmp_path)
    assert not human_path.exists()


def test_append_update_log_writes_daily_summary_section(tmp_path):
    from zer0share.update_log import append_update_log, update_log_human_path

    append_update_log(
        tmp_path,
        "daily_kline",
        "success",
        datetime(2026, 7, 7, 18, 20, tzinfo=CN_TZ),
        datetime(2026, 7, 7, 18, 20, 45, tzinfo=CN_TZ),
        {"end_date": "20260706"},
    )
    append_update_log(
        tmp_path,
        "daily_basic",
        "failed",
        datetime(2026, 7, 7, 18, 30, tzinfo=CN_TZ),
        datetime(2026, 7, 7, 18, 31, 15, tzinfo=CN_TZ),
        {"error": "timeout"},
    )

    text = update_log_human_path(tmp_path).read_text(encoding="utf-8")
    assert "### 今日汇总" in text
    assert "- 计划任务：2 项" in text
    assert "- 成功：1 项" in text
    assert "- 失败：1 项" in text
    assert "- 最新交易日：20260706" in text


def test_append_update_log_rebuilds_summary_without_duplicates(tmp_path):
    from zer0share.update_log import append_update_log, update_log_human_path

    append_update_log(
        tmp_path,
        "daily_kline",
        "success",
        datetime(2026, 7, 7, 18, 20, tzinfo=CN_TZ),
        datetime(2026, 7, 7, 18, 20, 45, tzinfo=CN_TZ),
        {"end_date": "20260706"},
    )
    append_update_log(
        tmp_path,
        "daily_basic",
        "success",
        datetime(2026, 7, 7, 18, 30, tzinfo=CN_TZ),
        datetime(2026, 7, 7, 18, 31, 15, tzinfo=CN_TZ),
        {"end_date": "20260706"},
    )

    text = update_log_human_path(tmp_path).read_text(encoding="utf-8")
    assert text.count("### 今日汇总") == 1
    assert text.count("## 2026-07-07") == 1


def test_append_update_log_serializes_concurrent_writes(tmp_path):
    from zer0share.update_log import append_update_log, update_log_path

    def write_entry(index):
        started_at = datetime(2026, 7, 7, 18, index, tzinfo=CN_TZ)
        append_update_log(
            tmp_path,
            "daily_kline",
            "success",
            started_at,
            started_at + timedelta(seconds=1),
            {"end_date": f"202607{index + 1:02d}"},
        )

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(write_entry, range(20)))

    lines = update_log_path(tmp_path).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 20
    assert len([json.loads(line) for line in lines]) == 20


def test_rebuild_human_log_skips_truncated_and_corrupt_jsonl_lines(tmp_path):
    from zer0share.update_log import rebuild_human_log, update_log_human_path, update_log_path

    valid = {
        "task_name": "daily_kline",
        "status": "success",
        "started_at": "2026-07-07T18:20:00+08:00",
        "finished_at": "2026-07-07T18:20:45+08:00",
        "details": {"end_date": "20260706"},
    }
    update_log_path(tmp_path).write_text(
        json.dumps(valid, ensure_ascii=False) + "\n{broken}\n{\"task_name\":",
        encoding="utf-8",
    )

    rebuild_human_log(tmp_path)

    text = update_log_human_path(tmp_path).read_text(encoding="utf-8")
    assert "日线行情" in text
    assert "更新到 20260706" in text
