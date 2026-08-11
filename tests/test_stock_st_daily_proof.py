import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from unittest.mock import MagicMock, patch

from zer0share.api import LocalPro
from zer0share.catalog import STOCK_ST_SPEC
from zer0share.storage import DailyPartitionStore, MetaStore
from zer0share.sync import SyncRuntime
from zer0share.sync._jobs import DailySyncJob
from zer0share.trading_calendar import TradingCalendar
from zer0share.stock_status_daily_proof import (
    NORMAL_SYNC_MODE,
    POST_SYNC_RECOVERY_MODE,
    load_stock_st_daily_proof,
    verify_normal_sync_stock_st_daily_proof,
    verify_stock_st_daily_proof,
    write_normal_sync_stock_st_daily_proof,
    write_post_sync_recovery_stock_st_daily_proof,
)
import zer0share.stock_status_daily_proof as stock_status_daily_proof
from zer0share.stock_status_coverage import (
    APPROVED_HOLE_DAYS,
    APPROVED_OFFICIAL_PROVEN_END,
    APPROVED_OFFICIAL_PROVEN_START,
    APPROVED_RECONSTRUCTION_SCRIPT_SHA256,
    APPROVED_REPORT_SHA256,
    APPROVED_UNPROVEN_BEFORE,
)


POST_BASELINE_DATE = "20260808"


def _stock_st_frame(date: str, *, empty: bool = False) -> pd.DataFrame:
    columns = ["ts_code", "name", "trade_date", "type", "type_name"]
    if empty:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "name": ["ST one"],
            "trade_date": [date],
            "type": ["ST"],
            "type_name": ["risk"],
        }
    )


def _daily_frame(date: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date],
            "open": [1.0],
            "high": [1.0],
            "low": [1.0],
            "close": [1.0],
            "pre_close": [1.0],
            "change": [0.0],
            "pct_chg": [0.0],
            "vol": [1.0],
            "amount": [1.0],
        }
    )


def _copy_coverage_ledger(data_dir: Path) -> None:
    target = data_dir / "stock" / "stock_status_coverage.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(
            {
                "ledger_version": 1,
                "rules": {
                    "unproven_before": APPROVED_UNPROVEN_BEFORE,
                    "official_proven_start": APPROVED_OFFICIAL_PROVEN_START,
                    "official_proven_end": APPROVED_OFFICIAL_PROVEN_END,
                    "official_hole_days_are_unproven": True,
                },
                "official_hole_days": list(APPROVED_HOLE_DAYS),
                "source": {
                    "report_path": "frozen/coverage.json",
                    "report_sha256": APPROVED_REPORT_SHA256,
                    "reconstruction_script_path": "frozen/reconstruct.py",
                    "reconstruction_script_sha256": APPROVED_RECONSTRUCTION_SCRIPT_SHA256,
                    "semantics": "frozen approved stock_st coverage ledger",
                },
            }
        ),
        encoding="utf-8",
    )


def _post_baseline_fixture(tmp_path: Path, *, empty: bool = False) -> Path:
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
        POST_BASELINE_DATE, _daily_frame(POST_BASELINE_DATE)
    )
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        POST_BASELINE_DATE, _stock_st_frame(POST_BASELINE_DATE, empty=empty)
    )
    _copy_coverage_ledger(tmp_path)
    return tmp_path / "stock" / "stock_st" / f"date={POST_BASELINE_DATE}" / "data.parquet"


def test_normal_sync_proof_binds_written_partition_and_is_exclusive(tmp_path):
    partition = _post_baseline_fixture(tmp_path)
    proof_path = write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)

    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    assert proof["trade_date"] == POST_BASELINE_DATE
    assert proof["query_status"] == "success"
    assert proof["partition_path"] == f"stock/stock_st/date={POST_BASELINE_DATE}/data.parquet"
    assert proof["row_count"] == 1
    assert proof["columns"] == pq.ParquetFile(partition).schema_arrow.names
    assert proof["mode"] == NORMAL_SYNC_MODE
    assert proof["sync_frontier"] == POST_BASELINE_DATE
    assert len(proof["file_sha256"]) == 64
    assert len(proof["body_digest"]) == 64
    assert verify_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)["body_digest"] == proof["body_digest"]

    with pytest.raises(FileExistsError):
        write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)


def test_successful_empty_stock_st_partition_is_proven(tmp_path):
    _post_baseline_fixture(tmp_path, empty=True)
    write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)

    proof = load_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)
    assert proof["row_count"] == 0
    result = LocalPro(tmp_path).stock_status_daily(trade_date=POST_BASELINE_DATE)
    assert result.to_dict("records") == [
        {
            "trade_date": POST_BASELINE_DATE,
            "ts_code": "000001.SZ",
            "is_st": False,
            "st_source": "zer0share_stock_st",
            "st_quality": "official_covered",
        }
    ]


def test_post_baseline_coverage_fails_closed_when_proof_is_missing(tmp_path):
    _post_baseline_fixture(tmp_path)

    with pytest.raises(FileNotFoundError, match="daily proof missing"):
        LocalPro(tmp_path).stock_status_daily(trade_date=POST_BASELINE_DATE)


def test_post_baseline_coverage_fails_closed_when_proof_is_tampered(tmp_path):
    _post_baseline_fixture(tmp_path)
    proof_path = write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    proof["row_count"] = 2
    proof_path.write_text(json.dumps(proof), encoding="utf-8")

    with pytest.raises(ValueError, match="body digest mismatch"):
        LocalPro(tmp_path).stock_status_daily(trade_date=POST_BASELINE_DATE)


def test_post_baseline_coverage_fails_closed_when_partition_is_tampered(tmp_path):
    partition = _post_baseline_fixture(tmp_path)
    write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)
    frame = pq.read_table(partition).to_pandas()
    frame.loc[0, "ts_code"] = "600000.SH"
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), partition)

    with pytest.raises(ValueError, match="file_sha256 mismatch"):
        LocalPro(tmp_path).stock_status_daily(trade_date=POST_BASELINE_DATE)


def test_proof_rejects_partition_rows_for_another_date(tmp_path):
    _post_baseline_fixture(tmp_path)
    partition = (
        tmp_path / "stock" / "stock_st" / f"date={POST_BASELINE_DATE}" / "data.parquet"
    )
    _stock_st_frame("20260809").to_parquet(partition, index=False)

    with pytest.raises(ValueError, match="differs from physical date"):
        write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)


def test_proof_rejects_impossible_calendar_date(tmp_path):
    with pytest.raises(ValueError, match="require a date"):
        write_post_sync_recovery_stock_st_daily_proof(
            tmp_path, "20269999", sync_frontier="20269999"
        )


def test_explicit_recovery_requires_and_records_a_frontier(tmp_path):
    _post_baseline_fixture(tmp_path)
    proof_path = write_post_sync_recovery_stock_st_daily_proof(
        tmp_path, POST_BASELINE_DATE, sync_frontier="20260811"
    )
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    assert proof["mode"] == POST_SYNC_RECOVERY_MODE
    assert proof["sync_frontier"] == "20260811"


def test_proof_requires_trade_date_and_ts_code_columns_when_built_and_loaded(tmp_path):
    partition_dir = tmp_path / "stock" / "stock_st" / f"date={POST_BASELINE_DATE}"
    partition_dir.mkdir(parents=True)
    pq.write_table(pa.Table.from_pandas(pd.DataFrame({"name": ["ST one"]}), preserve_index=False), partition_dir / "data.parquet")
    with pytest.raises(ValueError, match="schema missing required columns"):
        write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)

    _post_baseline_fixture(tmp_path)
    proof_path = write_normal_sync_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    proof["columns"] = ["name", "type"]
    body = {key: value for key, value in proof.items() if key != "body_digest"}
    proof["body_digest"] = stock_status_daily_proof._canonical_digest(body)
    proof_path.write_text(json.dumps(proof), encoding="utf-8")
    with pytest.raises(ValueError, match="invalid fields"):
        load_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)


def test_daily_sync_hook_runs_only_after_stock_st_partition_is_written(tmp_path):
    meta = MetaStore(tmp_path / "meta.duckdb")
    calendar_data = pd.DataFrame(
        {
            "exchange": ["SSE"],
            "cal_date": [POST_BASELINE_DATE],
            "is_open": [True],
            "pretrade_date": ["20260807"],
        }
    )
    cal_path = tmp_path / "stock" / "trade_cal" / "exchange=SSE" / "data.parquet"
    cal_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(calendar_data, preserve_index=False), cal_path)
    calendar = TradingCalendar(meta, today_fn=lambda: POST_BASELINE_DATE)
    calendar.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", POST_BASELINE_DATE)
    runtime = SyncRuntime(calendar=calendar, notifier=MagicMock(), meta=meta)
    store = DailyPartitionStore(tmp_path / "stock" / "stock_st")
    job = DailySyncJob(
        table_name="stock_st",
        spec=STOCK_ST_SPEC,
        fetch=lambda day: _stock_st_frame(day),
        store=store,
        write_empty=True,
        on_partition_written=lambda day: write_normal_sync_stock_st_daily_proof(tmp_path, day),
    )

    with patch("zer0share.sync._jobs.time.sleep"):
        job.run(runtime, start_date=POST_BASELINE_DATE, end_date=POST_BASELINE_DATE)

    assert store.exists(POST_BASELINE_DATE)
    assert load_stock_st_daily_proof(tmp_path, POST_BASELINE_DATE)["mode"] == NORMAL_SYNC_MODE
    assert meta.get_last_date("stock_st") == POST_BASELINE_DATE
    meta.close()


def test_sync_rerun_fails_closed_after_proof_hook_crash(tmp_path):
    meta = MetaStore(tmp_path / "meta.duckdb")
    calendar_data = pd.DataFrame(
        {
            "exchange": ["SSE"],
            "cal_date": [POST_BASELINE_DATE],
            "is_open": [True],
            "pretrade_date": ["20260807"],
        }
    )
    cal_path = tmp_path / "stock" / "trade_cal" / "exchange=SSE" / "data.parquet"
    cal_path.parent.mkdir(parents=True, exist_ok=True)
    calendar_data.to_parquet(cal_path, index=False)
    calendar = TradingCalendar(meta, today_fn=lambda: POST_BASELINE_DATE)
    calendar.load_from_parquet(tmp_path, ["SSE"])
    meta.update_last_date("trade_cal", POST_BASELINE_DATE)
    runtime = SyncRuntime(calendar=calendar, notifier=MagicMock(), meta=meta)
    store = DailyPartitionStore(tmp_path / "stock" / "stock_st")

    first = DailySyncJob(
        table_name="stock_st",
        spec=STOCK_ST_SPEC,
        fetch=lambda day: _stock_st_frame(day),
        store=store,
        write_empty=True,
        on_partition_written=lambda _day: (_ for _ in ()).throw(RuntimeError("proof crash")),
    )
    with patch("zer0share.sync._jobs.time.sleep"):
        with pytest.raises(RuntimeError, match="proof crash"):
            first.run(runtime, start_date=POST_BASELINE_DATE, end_date=POST_BASELINE_DATE)
    assert store.exists(POST_BASELINE_DATE)
    assert meta.get_last_date("stock_st") is None

    rerun = DailySyncJob(
        table_name="stock_st",
        spec=STOCK_ST_SPEC,
        fetch=lambda day: _stock_st_frame(day),
        store=store,
        write_empty=True,
        on_partition_written=lambda day: write_normal_sync_stock_st_daily_proof(
            tmp_path, day
        ),
        on_partition_exists=lambda day: verify_normal_sync_stock_st_daily_proof(
            tmp_path, day
        ),
    )
    with pytest.raises(FileNotFoundError, match="daily proof missing"):
        rerun.run(runtime, start_date=POST_BASELINE_DATE, end_date=POST_BASELINE_DATE)
    assert meta.get_last_date("stock_st") is None
    meta.close()
