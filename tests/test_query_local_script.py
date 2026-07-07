from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

from zer0share.schema import DAILY_COLS


REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "skills" / "zer0share-data" / "scripts" / "query_local.py"


def load_query_local_module():
    spec = importlib.util.spec_from_file_location("query_local_script", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec is not None
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def write_settings(path: Path, data_dir: Path) -> None:
    db_path = data_dir.parent / "meta.duckdb"
    log_path = data_dir.parent / "pipeline.log"
    path.write_text(
        "\n".join(
            [
                "[tushare]",
                'token = "dummy-token"',
                "",
                "[paths]",
                f'data_dir = "{data_dir.as_posix()}"',
                f'db_path = "{db_path.as_posix()}"',
                f'log_path = "{log_path.as_posix()}"',
                "",
                "[scheduler]",
                'trade_cal = "18:00"',
                'basic = "18:10"',
                'daily_kline = "18:20"',
                'adj_factor = "18:30"',
                'daily_basic = "18:40"',
                'stock_st = "18:50"',
                'suspend_d = "19:00"',
                'stk_limit = "19:10"',
                'index_daily = "19:20"',
                'index_weight = "19:30"',
                'industry = "19:40"',
                'ci_member = "19:50"',
                'fut_basic = "20:00"',
                'fut_daily = "20:10"',
                'fut_holding = "20:20"',
                'fut_wsr = "20:30"',
                'fut_settle = "20:40"',
                'fut_mapping = "20:50"',
                'ft_limit = "21:00"',
                'fut_monthly = "21:10"',
                'fut_index_daily = "21:20"',
                'fut_weekly_detail = "21:30"',
                'opt_basic = "21:40"',
                'opt_daily = "21:50"',
                'build_universe = "22:10"',
                "",
                "[notifier]",
                'wecom_webhook_url = ""',
                "enabled = false",
                "",
            ]
        ),
        encoding="utf-8",
    )


def write_daily_partition(data_dir: Path) -> None:
    row = {col: 1.0 for col in DAILY_COLS}
    row["ts_code"] = "000001.SZ"
    row["trade_date"] = "20240102"
    row["pre_close"] = 10.0
    row["open"] = 10.5
    row["high"] = 11.0
    row["low"] = 10.2
    row["close"] = 10.8
    row["change"] = 0.8
    row["pct_chg"] = 8.0
    row["vol"] = 1000.0
    row["amount"] = 2000.0

    target = data_dir / "stock" / "daily_kline" / "date=20240102"
    target.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([row]).to_parquet(target / "data.parquet", index=False)


def test_query_local_accepts_params_file(tmp_path, monkeypatch, capsys):
    module = load_query_local_module()
    data_dir = tmp_path / "data"
    write_daily_partition(data_dir)

    settings_path = tmp_path / "settings.toml"
    write_settings(settings_path, data_dir)

    params_path = tmp_path / "daily.json"
    params_path.write_text(
        '{"ts_code":"000001.SZ","start_date":"20240101","end_date":"20240131"}',
        encoding="utf-8",
    )

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "query_local.py",
            "daily",
            "--params-file",
            str(params_path),
            "--config",
            str(settings_path),
            "--head",
            "1",
        ],
    )

    module.main()

    output = capsys.readouterr().out
    assert "api=daily rows=1" in output
    assert "000001.SZ" in output



def test_query_local_rejects_non_object_json(tmp_path, monkeypatch):
    module = load_query_local_module()
    params_path = tmp_path / "bad.json"
    params_path.write_text('["not","an","object"]', encoding="utf-8")

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "query_local.py",
            "daily",
            "--params-file",
            str(params_path),
        ],
    )

    with pytest.raises(SystemExit, match="must contain a JSON object"):
        module.main()