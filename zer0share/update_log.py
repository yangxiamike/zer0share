from __future__ import annotations

import json
import os
import threading
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any


UPDATE_LOG_FILE = "update_log.jsonl"
UPDATE_LOG_HUMAN_FILE = "update_log_cn.md"
HUMAN_LOG_EXCLUDED_TASKS = {
    "scheduler_bootstrap",
    "scheduler_started",
    "scheduler_restarted_after_lock_fix",
    "scheduler_autostart_task_registered",
}
TASK_LABELS = {
    "trade_cal": "交易日历",
    "basic": "股票基础信息",
    "daily_kline": "日线行情",
    "adj_factor": "复权因子",
    "daily_basic": "每日指标",
    "stock_st": "ST状态",
    "suspend_d": "停复牌信息",
    "stk_limit": "涨跌停信息",
    "index_weight": "指数成分权重",
    "build_universe": "股票池构建",
}
_UPDATE_LOG_LOCK = threading.RLock()


def update_log_path(log_dir: Path) -> Path:
    return log_dir / UPDATE_LOG_FILE


def update_log_human_path(log_dir: Path) -> Path:
    return log_dir / UPDATE_LOG_HUMAN_FILE


def append_update_log(
    log_dir: Path,
    task_name: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    details: dict[str, Any] | None = None,
) -> Path:
    path = update_log_path(log_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    normalized_details = _normalize(details or {})
    payload = {
        "task_name": task_name,
        "status": status,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": round((finished_at - started_at).total_seconds(), 3),
        "details": normalized_details,
    }
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    with _UPDATE_LOG_LOCK:
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
        rebuild_human_log(log_dir)
    return path


def rebuild_human_log(log_dir: Path) -> Path:
    with _UPDATE_LOG_LOCK:
        return _rebuild_human_log_unlocked(log_dir)


def _rebuild_human_log_unlocked(log_dir: Path) -> Path:
    path = update_log_human_path(log_dir)
    entries = _load_human_entries(update_log_path(log_dir))
    if not entries:
        if path.exists():
            path.unlink()
        return path

    sections: list[str] = []
    grouped: dict[date, list[dict[str, Any]]] = defaultdict(list)
    for entry in entries:
        grouped[entry["log_date"]].append(entry)

    for log_date in sorted(grouped):
        day_entries = grouped[log_date]
        sections.append(f"## {log_date.isoformat()}")
        sections.extend(entry["line"] for entry in day_entries)
        summary_lines = _build_daily_summary(day_entries)
        if summary_lines:
            sections.append("")
            sections.append("### 今日汇总")
            sections.extend(summary_lines)
        sections.append("")

    text = "\n".join(sections).rstrip() + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_suffix(path.suffix + ".tmp")
    temporary_path.write_text(text, encoding="utf-8")
    temporary_path.replace(path)
    return path


def _load_human_entries(jsonl_path: Path) -> list[dict[str, Any]]:
    if not jsonl_path.exists():
        return []

    entries: list[dict[str, Any]] = []
    for raw in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not raw.strip():
            continue
        try:
            payload = json.loads(raw)
            task_name = str(payload["task_name"])
            started_at = datetime.fromisoformat(payload["started_at"])
            finished_at = datetime.fromisoformat(payload["finished_at"])
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            continue
        if task_name in HUMAN_LOG_EXCLUDED_TASKS:
            continue
        details = payload.get("details") or {}
        line = _format_human_entry(task_name, str(payload["status"]), started_at, finished_at, details)
        if not line:
            continue
        entries.append(
            {
                "task_name": task_name,
                "status": str(payload["status"]),
                "started_at": started_at,
                "finished_at": finished_at,
                "details": details,
                "log_date": started_at.astimezone().date(),
                "line": line,
            }
        )
    return entries


def _format_human_entry(
    task_name: str,
    status: str,
    started_at: datetime,
    finished_at: datetime,
    details: dict[str, Any],
) -> str | None:
    if task_name in HUMAN_LOG_EXCLUDED_TASKS:
        return None

    local_started_at = started_at.astimezone()
    status_text = "成功" if status == "success" else "失败"
    label = _task_label(task_name)
    summary = _build_summary(task_name, status, details)
    duration = _format_duration((finished_at - started_at).total_seconds())

    parts = [f"- {local_started_at:%H:%M} {label}：{status_text}"]
    if summary:
        parts.append(summary)
    parts.append(f"耗时 {duration}")
    return "，".join(parts) + "。"


def _build_daily_summary(entries: list[dict[str, Any]]) -> list[str]:
    success_count = sum(1 for entry in entries if entry["status"] == "success")
    failed_count = sum(1 for entry in entries if entry["status"] != "success")
    latest_trade_date = _latest_trade_date(entries)

    lines = [
        f"- 计划任务：{len(entries)} 项",
        f"- 成功：{success_count} 项",
        f"- 失败：{failed_count} 项",
    ]
    if latest_trade_date:
        lines.append(f"- 最新交易日：{latest_trade_date}")
    return lines


def _latest_trade_date(entries: list[dict[str, Any]]) -> str | None:
    dates: list[str] = []
    for entry in entries:
        end_date = entry["details"].get("end_date")
        if end_date:
            dates.append(str(end_date))
    if not dates:
        return None
    return max(dates)


def _task_label(task_name: str) -> str:
    if task_name.startswith("manual_backfill"):
        return "手动补数"
    if task_name.startswith("manual_schedule_update"):
        return "调度改期"
    return TASK_LABELS.get(task_name, task_name)


def _build_summary(task_name: str, status: str, details: dict[str, Any]) -> str:
    if status != "success":
        error = str(details.get("error", "")).strip()
        if error:
            return f"原因：{_truncate(error, 60)}"
        return ""

    if task_name == "build_universe":
        end_date = details.get("end_date")
        built_days = details.get("built_days")
        if end_date and built_days:
            return f"更新到 {end_date}，处理 {built_days} 个交易日"
        if end_date:
            return f"更新到 {end_date}"
        return ""

    if task_name.startswith("manual_backfill"):
        target_date = details.get("target_date")
        tables = details.get("tables") or []
        parts = []
        if target_date:
            parts.append(f"目标 {target_date}")
        if tables:
            parts.append(f"涉及 {len(tables)} 张表")
        return "，".join(parts)

    if task_name.startswith("manual_schedule_update"):
        window = details.get("window")
        build_universe_time = details.get("build_universe_time")
        parts = []
        if window:
            parts.append(f"统一调整到 {window}")
        if build_universe_time:
            parts.append(f"股票池 {build_universe_time}")
        return "，".join(parts)

    end_date = details.get("end_date")
    if end_date:
        return f"更新到 {end_date}"

    return ""


def _format_duration(total_seconds: float) -> str:
    seconds = max(int(round(total_seconds)), 0)
    if seconds < 60:
        return f"{seconds}秒"

    minutes, remain = divmod(seconds, 60)
    if minutes < 60:
        if remain == 0:
            return f"{minutes}分"
        return f"{minutes}分{remain}秒"

    hours, minutes = divmod(minutes, 60)
    if minutes == 0:
        return f"{hours}小时"
    return f"{hours}小时{minutes}分"


def _truncate(text: str, max_len: int) -> str:
    if len(text) <= max_len:
        return text
    return text[: max_len - 1] + "…"


def _normalize(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value
