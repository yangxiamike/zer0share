import json
from unittest.mock import patch

import pandas as pd
import pytest

from zer0share.radar import build_industry_radar_universe, export_industry_radar_panel
from zer0share.storage import DailyPartitionStore, SnapshotStore, write_trade_cal, write_universe


def _moneyflow(code: str, date: str) -> pd.DataFrame:
    values = {
        "ts_code": [code], "trade_date": [date],
        "buy_sm_vol": [0.0], "buy_sm_amount": [0.0], "sell_sm_vol": [0.0], "sell_sm_amount": [0.0],
        "buy_md_vol": [0.0], "buy_md_amount": [0.0], "sell_md_vol": [0.0], "sell_md_amount": [0.0],
        "buy_lg_vol": [2.0], "buy_lg_amount": [20.0], "sell_lg_vol": [1.0], "sell_lg_amount": [5.0],
        "buy_elg_vol": [3.0], "buy_elg_amount": [30.0], "sell_elg_vol": [1.0], "sell_elg_amount": [10.0],
        "net_mf_vol": [0.0], "net_mf_amount": [35.0],
    }
    return pd.DataFrame(values)


def test_build_industry_radar_universe_writes_only_sorted_research_pool(tmp_path):
    detail = pd.DataFrame({
        "trade_date": pd.to_datetime(["2024-01-03"] * 3),
        "ts_code": ["600000.SH", "000001.SZ", "000002.SZ"],
        "in_research_base": [True, True, False],
    })
    with (
        patch("zer0share.radar.build_universe_detail", return_value=detail),
        patch("zer0share.radar.write_universe") as write,
    ):
        count = build_industry_radar_universe(tmp_path, "20240103")

    assert count == 2
    args = write.call_args.args
    assert args[:3] == (tmp_path, "univ_research_base", "20240103")
    assert args[3]["ts_code"].tolist() == ["000001.SZ", "600000.SH"]
    assert args[3]["universe"].unique().tolist() == ["univ_research_base"]


def test_build_industry_radar_universe_rejects_empty_pool(tmp_path):
    detail = pd.DataFrame({
        "trade_date": pd.to_datetime(["2024-01-03"]),
        "ts_code": ["000002.SZ"],
        "in_research_base": [False],
    })
    with (
        patch("zer0share.radar.build_universe_detail", return_value=detail),
        patch("zer0share.radar.write_universe") as write,
        pytest.raises(ValueError, match="empty"),
    ):
        build_industry_radar_universe(tmp_path, "20240103")
    write.assert_not_called()


def test_export_industry_radar_panel_filters_research_universe_and_records_quality(tmp_path):
    dates = ["20240102", "20240103"]
    write_trade_cal(
        tmp_path, "SSE", pd.DataFrame({
            "exchange": ["SSE", "SSE"], "cal_date": dates, "is_open": [True, True],
            "pretrade_date": ["20231229", "20240102"],
        }),
    )
    write_universe(tmp_path, "univ_research_base", "20240103", pd.DataFrame({
        "trade_date": ["20240103"], "universe": ["univ_research_base"], "ts_code": ["000001.SZ"],
    }))
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(pd.DataFrame({
        "ts_code": ["000001.SZ"], "symbol": ["000001"], "name": ["平安银行"],
        "area": ["深圳"], "industry": ["银行"], "fullname": ["平安银行股份有限公司"],
        "enname": ["Ping An Bank"], "cnspell": ["PAYH"], "market": ["主板"],
        "exchange": ["SZSE"], "curr_type": ["CNY"], "list_status": ["L"],
        "list_date": ["19910403"], "delist_date": [None], "is_hs": ["S"],
        "act_name": [""], "act_ent_type": [""],
    }))
    SnapshotStore(tmp_path / "stock" / "industry" / "sw_member" / "data.parquet").write(pd.DataFrame({
        "l1_code": ["801010.SI", "801010.SI"], "l1_name": ["农林牧渔", "农林牧渔"],
        "l2_code": ["801011.SI", "801011.SI"], "l2_name": ["种植业", "种植业"],
        "ts_code": ["000001.SZ", "000001.SZ"], "in_date": ["20200101", "20100101"],
        "out_date": [None, None], "is_new": ["Y", "Y"],
    }))
    for trade_date in dates:
        DailyPartitionStore(tmp_path / "stock" / "moneyflow").write(trade_date, _moneyflow("000001.SZ", trade_date))
        # Deliberately include a non-universe stock in raw flow data.
        raw = _moneyflow("600000.SH", trade_date)
        raw.loc[:, "buy_lg_amount"] = 999.0
        stored = pd.concat([_moneyflow("000001.SZ", trade_date), raw], ignore_index=True)
        DailyPartitionStore(tmp_path / "stock" / "moneyflow").write(trade_date, stored)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(trade_date, pd.DataFrame({
            "ts_code": ["000001.SZ"], "trade_date": [trade_date], "open": [10.0], "high": [11.0],
            "low": [9.0], "close": [10.5], "pre_close": [10.0], "change": [0.5], "pct_chg": [5.0],
            "vol": [100.0], "amount": [1000.0],
        }))
        DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(trade_date, pd.DataFrame({
            "ts_code": ["000001.SZ"], "trade_date": [trade_date], "circ_mv": [5000.0],
        }))

    output_dir = tmp_path / "export"
    quality = export_industry_radar_panel(tmp_path, "20240102", "20240103", "20240103", output_dir)

    panel = pd.read_parquet(output_dir / "industry_radar_panel.parquet")
    saved_quality = json.loads((output_dir / "industry_radar_quality.json").read_text())
    assert panel["ts_code"].unique().tolist() == ["000001.SZ"]
    assert panel["stock_name"].unique().tolist() == ["平安银行"]
    assert panel["inst_net_flow"].tolist() == [35.0, 35.0]
    assert panel["circ_mv"].tolist() == [50000.0, 50000.0]
    assert quality.row_coverage == 1.0
    assert quality.duplicate_active_sw_mappings_removed == 1
    assert quality.universe_stocks_with_names == 1
    assert quality.universe_stocks_missing_names == 0
    assert saved_quality["raw_moneyflow_rows"] == 4
