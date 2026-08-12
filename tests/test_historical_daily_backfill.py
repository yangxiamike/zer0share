import importlib.util
import json
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


SCRIPT = Path(__file__).parents[1] / "scripts" / "backfill_tushare_daily_history.py"
SW_AUDIT_SCRIPT = Path(__file__).parents[1] / "scripts" / "audit_sw_history.py"


def _module():
    spec = importlib.util.spec_from_file_location("historical_daily_backfill", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _sw_audit_module():
    spec = importlib.util.spec_from_file_location("historical_sw_audit", SW_AUDIT_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_validation_rejects_wrong_date_and_duplicate_key():
    module = _module()
    table = module.TABLES[1]
    frame = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "000001.SZ"],
            "trade_date": ["20090106", "20090106"],
            "adj_factor": [1.0, 1.0],
        }
    )
    result = module._validate(frame, table, "20090105")
    assert result["valid"] is False
    assert result["duplicate_keys"] == 1
    assert result["bad_dates"] == ["20090106"]


def test_stage_roundtrip_and_digest_are_order_independent(tmp_path):
    module = _module()
    table = module.TABLES[1]
    frame = pd.DataFrame(
        {
            "ts_code": ["000002.SZ", "000001.SZ"],
            "trade_date": ["20090105", "20090105"],
            "adj_factor": [2.0, 1.0],
        }
    )
    path = tmp_path / "data.parquet"
    result = module._write_stage(path, frame, table, "20090105")
    assert result["valid"] is True
    reread = pq.read_table(path).to_pandas()
    assert module._frame_digest(reread, table) == module._frame_digest(frame, table)


def test_local_state_marks_schema_drift_as_damaged(tmp_path):
    module = _module()
    table = module.TABLES[1]
    path = tmp_path / "data.parquet"
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20090105"]}),
            preserve_index=False,
        ),
        path,
    )
    result = module._local_state(path, table, "20090105")
    assert result["state"] == "damaged"


def test_validation_accepts_local_datetime_trade_date():
    module = _module()
    table = module.TABLES[1]
    frame = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [pd.Timestamp("2009-01-05")],
            "adj_factor": [1.0],
        }
    )
    assert module._validate(frame, table, "20090105")["valid"] is True


def test_read_validated_does_not_inject_hive_partition_column(tmp_path):
    module = _module()
    table = module.TABLES[1]
    path = tmp_path / "date=20090105" / "data.parquet"
    path.parent.mkdir()
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": ["20090105"],
                    "adj_factor": [1.0],
                }
            ),
            preserve_index=False,
        ),
        path,
    )
    _, result = module._read_validated(path, table, "20090105")
    assert result["valid"] is True
    assert result["columns"] == list(table.columns)


def test_validation_rejects_empty_required_table_but_allows_empty_suspend():
    module = _module()

    required = module.TABLES[1]
    required_empty = pd.DataFrame(columns=required.columns)
    assert module._validate(required_empty, required, "20090105")["valid"] is False

    suspend = next(table for table in module.TABLES if table.name == "suspend_d")
    suspend_empty = pd.DataFrame(columns=suspend.columns)
    assert module._validate(suspend_empty, suspend, "20090105")["valid"] is True


def test_publish_rejects_staging_changed_after_dry_run(tmp_path):
    module = _module()
    table = module.TABLES[1]
    stage_root = tmp_path / "stage"
    stage = module._stage_partition(stage_root, table.name, "20090105")
    first = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20090105"], "adj_factor": [1.0]}
    )
    expected = module._write_stage(stage, first, table, "20090105")
    changed = first.assign(adj_factor=[2.0])
    module._write_stage(stage, changed, table, "20090105")

    with pytest.raises(RuntimeError, match="staging changed"):
        module._publish_record(
            tmp_path / "data",
            stage_root,
            {
                "action": "publish_missing",
                "table": table.name,
                "trade_date": "20090105",
                "staged": expected,
            },
        )


def test_publish_resumes_when_identical_target_appeared_after_dry_run(tmp_path):
    module = _module()
    table = module.TABLES[1]
    data_dir = tmp_path / "data"
    stage_root = tmp_path / "stage"
    stage = module._stage_partition(stage_root, table.name, "20090105")
    frame = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20090105"], "adj_factor": [1.0]}
    )
    expected = module._write_stage(stage, frame, table, "20090105")
    target = module._partition(data_dir, table.name, "20090105")
    target.parent.mkdir(parents=True)
    shutil.copy2(stage, target)

    result = module._publish_record(
        data_dir,
        stage_root,
        {
            "action": "publish_missing",
            "table": table.name,
            "trade_date": "20090105",
            "staged": expected,
        },
    )

    assert result["action"] == "reused_after_partial_publish"


def test_publish_never_overwrites_target_created_after_exists_check(tmp_path):
    module = _module()
    table = module.TABLES[1]
    data_dir = tmp_path / "data"
    stage_root = tmp_path / "stage"
    stage = module._stage_partition(stage_root, table.name, "20090105")
    expected_frame = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20090105"], "adj_factor": [1.0]}
    )
    expected = module._write_stage(stage, expected_frame, table, "20090105")
    target = module._partition(data_dir, table.name, "20090105")
    conflicting_frame = expected_frame.assign(adj_factor=[99.0])
    real_link = module.os.link

    def create_conflict_then_link(source, destination):
        module._write_stage(target, conflicting_frame, table, "20090105")
        return real_link(source, destination)

    with (
        patch.object(module.os, "link", side_effect=create_conflict_then_link),
        pytest.raises(RuntimeError, match="appeared during publish with different content"),
    ):
        module._publish_record(
            data_dir,
            stage_root,
            {
                "action": "publish_missing",
                "table": table.name,
                "trade_date": "20090105",
                "staged": expected,
            },
        )

    current = module._local_state(target, table, "20090105")
    assert current["digest"] == module._frame_digest(conflicting_frame, table)
    assert current["digest"] != expected["digest"]


def test_publish_rejects_reused_partition_digest_drift(tmp_path):
    module = _module()
    table = module.TABLES[1]
    data_dir = tmp_path / "data"
    target = module._partition(data_dir, table.name, "20090105")
    original = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20090105"], "adj_factor": [1.0]}
    )
    expected = module._write_stage(target, original, table, "20090105")
    module._write_stage(target, original.assign(adj_factor=[3.0]), table, "20090105")

    with pytest.raises(RuntimeError, match="reused partition changed"):
        module._publish_record(
            data_dir,
            tmp_path / "stage",
            {
                "action": "reuse_local",
                "table": table.name,
                "trade_date": "20090105",
                "local": {"state": "valid", **expected},
            },
        )


def test_fetch_retries_before_success_without_real_sleep():
    module = _module()
    attempts = []

    def fetch(trade_date):
        attempts.append(trade_date)
        if len(attempts) < 3:
            raise TimeoutError("retry")
        return pd.DataFrame()

    with patch.object(module.time, "sleep") as sleep:
        result = module._fetch_with_retries(fetch, "20090105")

    assert result.empty
    assert attempts == ["20090105"] * 3
    assert [call.args[0] for call in sleep.call_args_list] == [2, 5]


def test_publish_contract_binds_config_and_all_roots(tmp_path):
    module = _module()
    config_path = tmp_path / "settings.toml"
    config_path.write_text("version = 1\n", encoding="utf-8")
    data_dir = (tmp_path / "data").resolve()
    stage_root = (data_dir / ".backfill_staging" / module.TASK_ID).resolve()
    report_root = (tmp_path / "reports").resolve()
    dry = {
        "start_date": "20090105",
        "end_date": "20161230",
        "run_contract": {
            "config_path": str(config_path.resolve()),
            "config_sha256": module._file_sha256(config_path),
            "data_dir": str(data_dir),
            "stage_root": str(stage_root),
            "report_root": str(report_root),
            "start_date": "20090105",
            "end_date": "20161230",
            "publish_operation": "missing-only-atomic",
            "tables": module._expected_table_contract(),
        },
    }
    module._verify_publish_contract(config_path.resolve(), data_dir, stage_root, report_root, dry)

    config_path.write_text("version = 2\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="contract no longer matches"):
        module._verify_publish_contract(config_path.resolve(), data_dir, stage_root, report_root, dry)


def test_publish_failure_is_retained_in_append_only_ledger(tmp_path):
    module = _module()
    table = module.TABLES[1]
    repo_root = (tmp_path / "repo").resolve()
    data_dir = (tmp_path / "data").resolve()
    config_path = (tmp_path / "settings.toml").resolve()
    config_path.write_text("test = true\n", encoding="utf-8")
    stage_root = (data_dir / ".backfill_staging" / module.TASK_ID).resolve()
    report_root = (repo_root / "docs" / "superpowers" / "reports" / module.TASK_ID).resolve()
    report_root.mkdir(parents=True)
    stage = module._stage_partition(stage_root, table.name, "20090105")
    frame = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20090105"], "adj_factor": [1.0]}
    )
    expected = module._write_stage(stage, frame, table, "20090105")
    dry = {
        "phase": "dry-run",
        "start_date": "20090105",
        "end_date": "20090105",
        "failures": 0,
        "conflicts": 0,
        "publish_allowed": True,
        "run_contract": {
            "config_path": str(config_path),
            "config_sha256": module._file_sha256(config_path),
            "data_dir": str(data_dir),
            "stage_root": str(stage_root),
            "report_root": str(report_root),
            "start_date": "20090105",
            "end_date": "20090105",
            "publish_operation": "missing-only-atomic",
            "tables": module._expected_table_contract(),
        },
        "records_detail": [
            {
                "action": "publish_missing",
                "table": table.name,
                "trade_date": "20090105",
                "staged": expected,
            }
        ],
    }
    (report_root / "dry_run.json").write_text(json.dumps(dry), encoding="utf-8")
    module._write_stage(stage, frame.assign(adj_factor=[9.0]), table, "20090105")

    with (
        patch.object(module, "REPO_ROOT", repo_root),
        patch.object(module, "load_config", return_value=SimpleNamespace(data_dir=data_dir)),
        pytest.raises(RuntimeError, match="staging changed"),
    ):
        module.publish(config_path)

    ledger = [
        json.loads(line)
        for line in (report_root / "publish_ledger.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert [entry["state"] for entry in ledger] == ["started", "failed"]


def test_sw_audit_uses_injected_fetch_and_temp_paths(tmp_path):
    module = _sw_audit_module()
    frame = pd.DataFrame({column: [""] for column in module.SW_MEMBER_COLS})
    frame.loc[0, "ts_code"] = "000001.SZ"
    frame.loc[0, "l1_code"] = "801010.SI"
    frame.loc[0, "l3_code"] = "850111.SI"
    frame.loc[0, "in_date"] = "20090105"
    frame.loc[0, "out_date"] = None
    local_path = tmp_path / "local.parquet"
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), local_path)
    calls = []

    result = module.run_networked_staging_audit(
        fetch_sw_members=lambda: calls.append("fetch") or frame.copy(),
        stage_path=tmp_path / "stage" / "data.parquet",
        local_path=local_path,
        output_path=tmp_path / "report" / "sw_history_audit.json",
    )

    assert calls == ["fetch"]
    assert result["identical"] is True
    assert (tmp_path / "stage" / "data.parquet").exists()
