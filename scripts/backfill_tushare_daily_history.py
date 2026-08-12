"""Controlled Tushare backfill for historical daily stock partitions.

This is deliberately separate from the normal sync command.  ``dry-run`` fetches
and validates source rows into an isolated staging area.  ``publish`` only
publishes missing partitions after a clean dry-run; existing equal partitions
are reused and any difference blocks the whole publication.
"""

from __future__ import annotations

import argparse
import duckdb
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from zer0share.config import load_config  # noqa: E402
from zer0share.fetcher import TushareFetcher  # noqa: E402
from zer0share.schema import (  # noqa: E402
    ADJ_FACTOR_COLS,
    DAILY_BASIC_COLS,
    DAILY_COLS,
    STK_LIMIT_COLS,
    SUSPEND_D_COLS,
)
from zer0share.storage import read_trade_cal  # noqa: E402


TASK_ID = "tushare_daily_20090105_20161230"
DEFAULT_CONFIG = REPO_ROOT / "config" / "settings.toml"


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[str, ...]
    fetch_method: str
    allow_empty: bool = False

    @property
    def key(self) -> tuple[str, str]:
        return ("trade_date", "ts_code")


TABLES = (
    Table("daily_kline", tuple(DAILY_COLS), "fetch_daily_kline"),
    Table("adj_factor", tuple(ADJ_FACTOR_COLS), "fetch_adj_factor"),
    Table("daily_basic", tuple(DAILY_BASIC_COLS), "fetch_daily_basic"),
    Table("stk_limit", tuple(STK_LIMIT_COLS), "fetch_stk_limit"),
    Table("suspend_d", tuple(SUSPEND_D_COLS), "fetch_suspend_d", allow_empty=True),
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_default(value):
    if isinstance(value, Path):
        return str(value)
    if hasattr(value, "item"):
        return value.item()
    raise TypeError(type(value).__name__)


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=_json_default) + "\n",
        encoding="utf-8",
    )
    os.replace(temp, path)


def _append_jsonl(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, ensure_ascii=False, default=_json_default) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _partition(data_dir: Path, table: str, trade_date: str) -> Path:
    return data_dir / "stock" / table / f"date={trade_date}" / "data.parquet"


def _stage_partition(stage_root: Path, table: str, trade_date: str) -> Path:
    return stage_root / table / f"date={trade_date}" / "data.parquet"


def _schema_signature(frame: pd.DataFrame) -> dict[str, str]:
    return {str(column): str(dtype) for column, dtype in frame.dtypes.items()}


def _normalize(frame: pd.DataFrame, table: Table) -> pd.DataFrame:
    missing = [column for column in table.columns if column not in frame.columns]
    extra = [column for column in frame.columns if column not in table.columns]
    if missing or extra:
        raise ValueError(f"schema mismatch missing={missing} extra={extra}")
    result = frame.loc[:, table.columns].copy()
    if "trade_date" in result:
        parsed = pd.to_datetime(result["trade_date"], errors="coerce")
        original = result["trade_date"].astype("string").str.replace("-", "", regex=False)
        result["trade_date"] = parsed.dt.strftime("%Y%m%d").astype("string").fillna(original)
    if "ts_code" in result:
        result["ts_code"] = result["ts_code"].astype("string")
    return result.sort_values(list(table.key), kind="stable").reset_index(drop=True)


def _frame_digest(frame: pd.DataFrame, table: Table) -> str:
    normalized = _normalize(frame, table)
    hashed = pd.util.hash_pandas_object(normalized, index=False).values.tobytes()
    return hashlib.sha256(hashed).hexdigest()


def _validate(frame: pd.DataFrame, table: Table, trade_date: str) -> dict[str, object]:
    normalized = _normalize(frame, table)
    null_keys = int(normalized.loc[:, table.key].isna().any(axis=1).sum())
    duplicate_keys = int(normalized.duplicated(list(table.key)).sum())
    bad_dates = []
    if not normalized.empty:
        dates = set(normalized["trade_date"].dropna().astype(str))
        bad_dates = sorted(dates - {trade_date})
    empty_not_allowed = normalized.empty and not table.allow_empty
    valid = null_keys == 0 and duplicate_keys == 0 and not bad_dates and not empty_not_allowed
    return {
        "valid": valid,
        "rows": len(normalized),
        "null_keys": null_keys,
        "duplicate_keys": duplicate_keys,
        "bad_dates": bad_dates,
        "empty_not_allowed": empty_not_allowed,
        "columns": list(normalized.columns),
        "schema": _schema_signature(normalized),
        "digest": _frame_digest(normalized, table),
    }


def _read_validated(path: Path, table: Table, trade_date: str) -> tuple[pd.DataFrame, dict[str, object]]:
    # ParquetFile reads the physical file only.  pq.read_table treats parent
    # ``date=...`` directories as a Hive dataset and injects an extra column.
    frame = pq.ParquetFile(path).read().to_pandas()
    audit = _validate(frame, table, trade_date)
    audit["file_sha256"] = _file_sha256(path)
    return frame, audit


def _write_stage(path: Path, frame: pd.DataFrame, table: Table, trade_date: str) -> dict[str, object]:
    normalized = _normalize(frame, table)
    before = _validate(normalized, table, trade_date)
    if not before["valid"]:
        raise ValueError(f"source validation failed: {before}")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".parquet.tmp")
    pq.write_table(pa.Table.from_pandas(normalized, preserve_index=False), temp)
    reread = pq.ParquetFile(temp).read().to_pandas()
    after = _validate(reread, table, trade_date)
    if not after["valid"] or after["rows"] != before["rows"] or after["digest"] != before["digest"]:
        temp.unlink(missing_ok=True)
        raise ValueError(f"staging reread mismatch before={before} after={after}")
    after["file_sha256"] = _file_sha256(temp)
    os.replace(temp, path)
    return after


def _trading_days(data_dir: Path, start: str, end: str) -> list[str]:
    calendar = read_trade_cal(data_dir, "SSE")
    if calendar.empty:
        raise FileNotFoundError("SSE trade_cal is missing")
    dates = calendar["cal_date"].astype(str).str.replace("-", "", regex=False)
    opens = calendar["is_open"].astype(bool)
    return sorted(dates.loc[opens & dates.between(start, end)].tolist())


def _local_state(path: Path, table: Table, trade_date: str) -> dict[str, object]:
    if not path.exists():
        return {"state": "missing"}
    try:
        _, audit = _read_validated(path, table, trade_date)
    except Exception as exc:
        return {"state": "damaged", "error": f"{type(exc).__name__}: {exc}"}
    return {"state": "valid" if audit["valid"] else "damaged", **audit}


def _bulk_local_states(
    data_dir: Path, table: Table, days: list[str], start: str, end: str
) -> dict[str, dict[str, object]]:
    """Audit keys for a date range with one DuckDB scan instead of thousands of reads."""
    states = {
        trade_date: (
            {"state": "valid", "rows": 0, "empty_partition": True}
            if _partition(data_dir, table.name, trade_date).exists()
            else {"state": "missing"}
        )
        for trade_date in days
    }
    pattern = data_dir / "stock" / table.name / "date=*" / "data.parquet"
    if not pattern.parent.parent.exists():
        return states
    sql = """
        SELECT
            replace(CAST(date AS VARCHAR), '-', '') AS partition_date,
            count(*) AS rows,
            count(*) FILTER (WHERE ts_code IS NULL OR trade_date IS NULL) AS null_keys,
            count(*) - count(DISTINCT concat(ts_code, '|', CAST(trade_date AS VARCHAR))) AS duplicate_keys,
            count(*) FILTER (
                WHERE replace(CAST(trade_date AS VARCHAR), '-', '')
                      <> replace(CAST(date AS VARCHAR), '-', '')
            ) AS bad_date_rows
        FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
        WHERE replace(CAST(date AS VARCHAR), '-', '') BETWEEN ? AND ?
        GROUP BY 1
    """
    rows = duckdb.connect().execute(sql, [str(pattern), start, end]).fetchdf()
    for row in rows.to_dict("records"):
        trade_date = str(row["partition_date"])
        valid = int(row["null_keys"]) == 0 and int(row["duplicate_keys"]) == 0 and int(row["bad_date_rows"]) == 0
        states[trade_date] = {
            "state": "valid" if valid else "damaged",
            "rows": int(row["rows"]),
            "null_keys": int(row["null_keys"]),
            "duplicate_keys": int(row["duplicate_keys"]),
            "bad_date_rows": int(row["bad_date_rows"]),
        }
    return states


def _fetch_with_retries(fetch: Callable[[str], pd.DataFrame], trade_date: str) -> pd.DataFrame:
    delays = (0, 2, 5, 15)
    last_error: Exception | None = None
    for attempt, delay in enumerate(delays, start=1):
        if delay:
            time.sleep(delay)
        try:
            frame = fetch(trade_date)
            return frame if frame is not None else pd.DataFrame()
        except Exception as exc:
            last_error = exc
            if attempt == len(delays):
                raise
    assert last_error is not None
    raise last_error


def dry_run(config_path: Path, start: str, end: str, refresh_stage: bool) -> dict[str, object]:
    config_path = config_path.resolve()
    cfg = load_config(config_path)
    data_dir = cfg.data_dir.resolve()
    days = _trading_days(data_dir, start, end)
    stage_root = data_dir / ".backfill_staging" / TASK_ID
    report_root = (REPO_ROOT / "docs" / "superpowers" / "reports" / TASK_ID).resolve()
    ledger = report_root / "request_ledger.jsonl"
    fetcher = TushareFetcher(cfg.tushare_token)
    bulk_states = {
        table.name: _bulk_local_states(data_dir, table, days, start, end)
        for table in TABLES
    }
    records: list[dict[str, object]] = []
    failures = 0
    conflicts = 0

    for day_index, trade_date in enumerate(days, start=1):
        for table in TABLES:
            target = _partition(data_dir, table.name, trade_date)
            local = bulk_states[table.name][trade_date]
            # Every 2009 open day is fetched.  Later years are fetched only when
            # the local partition is missing or invalid.
            must_fetch = trade_date[:4] == "2009" or local["state"] != "valid"
            record: dict[str, object] = {
                "table": table.name,
                "trade_date": trade_date,
                "target": str(target),
                "local": local,
                "action": "reuse_local" if not must_fetch else "fetch",
            }
            if not must_fetch:
                local = _local_state(target, table, trade_date)
                if local["state"] != "valid":
                    raise RuntimeError(f"partition changed during dry-run: {target}")
                record["local"] = local
                records.append(record)
                continue

            stage = _stage_partition(stage_root, table.name, trade_date)
            try:
                recoverable = stage.with_suffix(".parquet.tmp")
                if not stage.exists() and recoverable.exists() and not refresh_stage:
                    _, staged = _read_validated(recoverable, table, trade_date)
                    if not staged["valid"]:
                        raise ValueError(f"invalid recoverable stage: {staged}")
                    os.replace(recoverable, stage)
                    source = "staging_recovered"
                elif stage.exists() and not refresh_stage:
                    _, staged = _read_validated(stage, table, trade_date)
                    if not staged["valid"]:
                        raise ValueError(f"invalid cached stage: {staged}")
                    source = "staging_cache"
                else:
                    fetch = getattr(fetcher, table.fetch_method)
                    frame = _fetch_with_retries(fetch, trade_date)
                    staged = _write_stage(stage, frame, table, trade_date)
                    source = "tushare_pro"
                    time.sleep(0.12)
                record.update({"source": source, "staging": str(stage), "staged": staged})
                if local["state"] == "valid":
                    # Only 2009 valid partitions are fetched for comparison.
                    # Read them here to obtain the semantic digest.
                    _, detailed_local = _read_validated(target, table, trade_date)
                    record["local"] = detailed_local | {"state": "valid"}
                    if detailed_local["digest"] == staged["digest"] and detailed_local["rows"] == staged["rows"]:
                        record["action"] = "reuse_equal"
                    else:
                        record["action"] = "conflict"
                        conflicts += 1
                elif local["state"] == "missing":
                    record["action"] = "publish_missing"
                else:
                    record["action"] = "conflict_damaged"
                    conflicts += 1
                request_state = "success_empty" if staged["rows"] == 0 else "success_rows"
                _append_jsonl(
                    ledger,
                    {
                        "requested_at": _utc_now(),
                        "table": table.name,
                        "trade_date": trade_date,
                        "source": source,
                        "request_state": request_state,
                        "rows": staged["rows"],
                        "validation": "pass",
                    },
                )
            except Exception as exc:
                failures += 1
                record.update(
                    {
                        "action": "failed",
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                _append_jsonl(
                    ledger,
                    {
                        "requested_at": _utc_now(),
                        "table": table.name,
                        "trade_date": trade_date,
                        "request_state": "failed",
                        "error_type": type(exc).__name__,
                        "validation": "fail",
                    },
                )
            records.append(record)
        if day_index % 20 == 0 or day_index == len(days):
            print(f"dry-run progress {day_index}/{len(days)} days", flush=True)

    summary = {
        "generated_at": _utc_now(),
        "phase": "dry-run",
        "source": "configured Tushare Pro",
        "calendar": "local SSE trade_cal, is_open=1",
        "start_date": start,
        "end_date": end,
        "trading_days": len(days),
        "records": len(records),
        "failures": failures,
        "conflicts": conflicts,
        "actions": pd.Series([row["action"] for row in records]).value_counts().to_dict(),
        "rows_by_table": {
            table.name: int(sum(row.get("staged", {}).get("rows", 0) for row in records if row["table"] == table.name))
            for table in TABLES
        },
        "publish_allowed": failures == 0 and conflicts == 0,
        "run_contract": {
            "config_path": str(config_path),
            "config_sha256": _file_sha256(config_path),
            "data_dir": str(data_dir),
            "stage_root": str(stage_root.resolve()),
            "report_root": str(report_root),
            "start_date": start,
            "end_date": end,
            "publish_operation": "missing-only-atomic",
            "tables": [
                {
                    "name": table.name,
                    "columns": list(table.columns),
                    "fetch_method": table.fetch_method,
                    "allow_empty": table.allow_empty,
                }
                for table in TABLES
            ],
        },
        "records_detail": records,
    }
    _write_json(report_root / "dry_run.json", summary)
    print(json.dumps({key: value for key, value in summary.items() if key != "records_detail"}, ensure_ascii=False, indent=2))
    return summary


def _expected_table_contract() -> list[dict[str, object]]:
    return [
        {
            "name": table.name,
            "columns": list(table.columns),
            "fetch_method": table.fetch_method,
            "allow_empty": table.allow_empty,
        }
        for table in TABLES
    ]


def _verify_publish_contract(
    config_path: Path,
    data_dir: Path,
    stage_root: Path,
    report_root: Path,
    dry: dict[str, object],
) -> None:
    expected = {
        "config_path": str(config_path),
        "config_sha256": _file_sha256(config_path),
        "data_dir": str(data_dir),
        "stage_root": str(stage_root),
        "report_root": str(report_root),
        "start_date": dry.get("start_date"),
        "end_date": dry.get("end_date"),
        "publish_operation": "missing-only-atomic",
        "tables": _expected_table_contract(),
    }
    if dry.get("run_contract") != expected:
        raise RuntimeError("dry-run contract no longer matches config, roots, range, or publish operation")


def _matches_expected(state: dict[str, object], expected: dict[str, object]) -> bool:
    return (
        state.get("state") == "valid"
        and state.get("rows") == expected.get("rows")
        and state.get("digest") == expected.get("digest")
        and state.get("file_sha256") == expected.get("file_sha256")
    )


def _publish_record(
    data_dir: Path,
    stage_root: Path,
    source_record: dict[str, object],
) -> dict[str, object]:
    action = source_record["action"]
    if action not in {"publish_missing", "reuse_equal", "reuse_local"}:
        raise RuntimeError(f"unexpected dry-run action: {action}")
    table = next(item for item in TABLES if item.name == source_record["table"])
    trade_date = str(source_record["trade_date"])
    target = _partition(data_dir, table.name, trade_date)
    if action in {"reuse_equal", "reuse_local"}:
        current = _local_state(target, table, trade_date)
        expected_local = source_record["local"]
        if not _matches_expected(current, expected_local):
            raise RuntimeError(f"reused partition changed after dry-run: {target}")
        return {"table": table.name, "trade_date": trade_date, "action": "reused"}

    stage = _stage_partition(stage_root, table.name, trade_date)
    _, staged = _read_validated(stage, table, trade_date)
    expected_stage = source_record["staged"]
    if not _matches_expected({"state": "valid", **staged}, expected_stage):
        raise RuntimeError(f"staging changed after dry-run: {stage}")
    if target.exists():
        current = _local_state(target, table, trade_date)
        if not _matches_expected(current, expected_stage):
            raise RuntimeError(f"target appeared after dry-run with different content: {target}")
        return {
            "table": table.name,
            "trade_date": trade_date,
            "action": "reused_after_partial_publish",
            "rows": staged["rows"],
        }

    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        prefix=f".{target.name}.publish-",
        suffix=".tmp",
        dir=target.parent,
        delete=False,
    ) as handle:
        temp = Path(handle.name)
    try:
        shutil.copy2(stage, temp)
        reread = _local_state(temp, table, trade_date)
        if not _matches_expected(reread, expected_stage):
            raise RuntimeError(f"atomic publish temp validation failed: {temp}")
        try:
            # A hard link is an atomic create-if-absent operation. Unlike
            # os.replace(), it can never overwrite a target that appears after
            # the exists() check above.
            os.link(temp, target)
        except FileExistsError:
            current = _local_state(target, table, trade_date)
            if not _matches_expected(current, expected_stage):
                raise RuntimeError(
                    f"target appeared during publish with different content: {target}"
                )
            return {
                "table": table.name,
                "trade_date": trade_date,
                "action": "reused_after_partial_publish",
                "rows": staged["rows"],
            }
        published = _local_state(target, table, trade_date)
        if not _matches_expected(published, expected_stage):
            raise RuntimeError(f"published target changed before verification: {target}")
    finally:
        temp.unlink(missing_ok=True)
    return {
        "table": table.name,
        "trade_date": trade_date,
        "action": "published",
        "rows": staged["rows"],
    }


def publish(config_path: Path) -> dict[str, object]:
    config_path = config_path.resolve()
    cfg = load_config(config_path)
    data_dir = cfg.data_dir.resolve()
    stage_root = (data_dir / ".backfill_staging" / TASK_ID).resolve()
    report_root = (REPO_ROOT / "docs" / "superpowers" / "reports" / TASK_ID).resolve()
    dry_path = report_root / "dry_run.json"
    if not dry_path.exists():
        raise FileNotFoundError("dry-run report not found")
    dry_bytes = dry_path.read_bytes()
    dry = json.loads(dry_bytes.decode("utf-8"))
    if not dry.get("publish_allowed"):
        raise RuntimeError(
            f"publication blocked: failures={dry.get('failures')} conflicts={dry.get('conflicts')}"
        )
    _verify_publish_contract(config_path, data_dir, stage_root, report_root, dry)

    records: list[dict[str, object]] = []
    publish_ledger = report_root / "publish_ledger.jsonl"
    dry_run_sha256 = hashlib.sha256(dry_bytes).hexdigest()
    for source_record in dry["records_detail"]:
        identity = {
            "recorded_at": _utc_now(),
            "dry_run_sha256": dry_run_sha256,
            "table": source_record["table"],
            "trade_date": source_record["trade_date"],
        }
        _append_jsonl(publish_ledger, {**identity, "state": "started"})
        try:
            record = _publish_record(data_dir, stage_root, source_record)
        except Exception as exc:
            _append_jsonl(
                publish_ledger,
                {
                    **identity,
                    "state": "failed",
                    "error": f"{type(exc).__name__}: {exc}",
                },
            )
            raise
        records.append(record)
        _append_jsonl(publish_ledger, {**identity, "state": "completed", "action": record["action"]})

    summary = {
        "generated_at": _utc_now(),
        "phase": "publish",
        "dry_run": str(dry_path),
        "dry_run_sha256": dry_run_sha256,
        "run_contract": dry["run_contract"],
        "actions": pd.Series([row["action"] for row in records]).value_counts().to_dict(),
        "published_rows_by_table": {
            table.name: int(sum(row.get("rows", 0) for row in records if row["table"] == table.name))
            for table in TABLES
        },
        "records": records,
    }
    _write_json(report_root / "publish.json", summary)
    print(json.dumps({key: value for key, value in summary.items() if key != "records"}, ensure_ascii=False, indent=2))
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("dry-run", "publish"))
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--start-date", default="20090105")
    parser.add_argument("--end-date", default="20161230")
    parser.add_argument("--refresh-stage", action="store_true")
    return parser.parse_args()


def main() -> None:
    logger.disable("zer0share.fetcher")
    args = parse_args()
    if args.phase == "dry-run":
        dry_run(args.config.resolve(), args.start_date, args.end_date, args.refresh_stage)
    else:
        publish(args.config.resolve())


if __name__ == "__main__":
    main()
