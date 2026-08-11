from datetime import date, timedelta
from unittest.mock import patch

import pandas as pd
import pytest

from zer0share.storage import (
    DailyPartitionStore,
    IndexWeightStore,
    SnapshotStore,
    write_trade_cal,
    write_universe,
)
from zer0share.universe import build_universe_detail, build_universes, build_universes_range


ALL_UNIVERSE_NAMES = [
    "univ_research_base",
    "univ_trade_base",
    "univ_trade_mainboard",
    "univ_trade_hs300",
    "univ_trade_zz500",
    "univ_trade_zz1000",
]
INDEX_CODES = ["399300.SZ", "000905.SH", "000852.SH"]


def _basic(codes: list[str], trade_date: date) -> pd.DataFrame:
    return _basic_with_market_exchange(codes, trade_date)


def _basic_with_market_exchange(
    codes: list[str],
    trade_date: date,
    market_by_code: dict[str, str] | None = None,
    exchange_by_code: dict[str, str] | None = None,
) -> pd.DataFrame:
    market_by_code = market_by_code or {}
    exchange_by_code = exchange_by_code or {}
    return pd.DataFrame(
        {
            "ts_code": codes,
            "symbol": [code.split(".")[0] for code in codes],
            "name": [f"Stock{i:02d}" for i in range(len(codes))],
            "area": ["深圳"] * len(codes),
            "industry": ["行业"] * len(codes),
            "fullname": [f"Stock {i:02d}" for i in range(len(codes))],
            "enname": [f"Stock {i:02d}" for i in range(len(codes))],
            "cnspell": ["stock"] * len(codes),
            "market": [market_by_code.get(code, "主板") for code in codes],
            "exchange": [exchange_by_code.get(code, "SZSE") for code in codes],
            "curr_type": ["CNY"] * len(codes),
            "list_status": ["L"] * len(codes),
            "list_date": [trade_date - timedelta(days=365)] * len(codes),
            "delist_date": [None] * len(codes),
            "is_hs": ["N"] * len(codes),
            "act_name": [""] * len(codes),
            "act_ent_type": [""] * len(codes),
        }
    )


def _daily(codes: list[str], trade_date: date, amount: float = 20000.0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ts_code": codes,
            "trade_date": [trade_date] * len(codes),
            "open": [10.0] * len(codes),
            "high": [11.0] * len(codes),
            "low": [9.0] * len(codes),
            "close": [10.5] * len(codes),
            "pre_close": [10.0] * len(codes),
            "change": [0.5] * len(codes),
            "pct_chg": [5.0] * len(codes),
            "vol": [1000.0] * len(codes),
            "amount": [amount] * len(codes),
        }
    )


def _daily_basic(codes: list[str], trade_date: date, total_mv: list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ts_code": codes,
            "trade_date": [trade_date] * len(codes),
            "close": [10.5] * len(codes),
            "turnover_rate": [1.0] * len(codes),
            "turnover_rate_f": [1.0] * len(codes),
            "volume_ratio": [1.0] * len(codes),
            "pe": [10.0] * len(codes),
            "pe_ttm": [10.0] * len(codes),
            "pb": [1.0] * len(codes),
            "ps": [1.0] * len(codes),
            "ps_ttm": [1.0] * len(codes),
            "dv_ratio": [0.0] * len(codes),
            "dv_ttm": [0.0] * len(codes),
            "total_share": [1000.0] * len(codes),
            "float_share": [1000.0] * len(codes),
            "free_share": [1000.0] * len(codes),
            "total_mv": total_mv,
            "circ_mv": total_mv,
        }
    )


def _write_default_status_tables(tmp_path, trade_date: date, codes: list[str]) -> None:
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(columns=["ts_code", "name", "trade_date", "type", "type_name"]),
    )
    DailyPartitionStore(tmp_path / "stock" / "suspend_d").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(columns=["ts_code", "trade_date", "suspend_timing", "suspend_type"]),
    )
    DailyPartitionStore(tmp_path / "stock" / "stk_limit").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(
            {
                "trade_date": [trade_date] * len(codes),
                "ts_code": codes,
                "pre_close": [10.0] * len(codes),
                "up_limit": [12.0] * len(codes),
                "down_limit": [8.0] * len(codes),
            }
        ),
    )


def _write_index_weights(
    tmp_path,
    trade_date: date,
    members_by_index: dict[str, list[str]],
) -> None:
    for index_code, members in members_by_index.items():
        IndexWeightStore(tmp_path / "index" / "index_weight").write(
            index_code,
            trade_date.strftime("%Y%m%d"),
            pd.DataFrame(
                {
                    "index_code": [index_code] * len(members),
                    "con_code": members,
                    "trade_date": [trade_date] * len(members),
                    "weight": [50.0] * len(members),
                }
            ),
        )


def test_build_universe_detail_applies_core_filters(tmp_path):
    trade_date = date(2024, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, trade_date))

    for offset in range(20):
        day = trade_date - timedelta(days=19 - offset)
        df = _daily(codes, day)
        df.loc[df["ts_code"] == "000005.SZ", "amount"] = 1000.0
        if day == trade_date:
            df.loc[df["ts_code"] == "000004.SZ", ["open", "high", "low", "close"]] = 12.0
            df.loc[df["ts_code"] == "000007.SZ", ["open", "high", "low", "close"]] = 8.0
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(day.strftime("%Y%m%d"), df)

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(20, 0, -1))),
    )
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(
            {
                "ts_code": ["000002.SZ"],
                "name": ["ST示例"],
                "trade_date": [trade_date],
                "type": ["ST"],
                "type_name": ["风险警示板"],
            }
        ),
    )
    DailyPartitionStore(tmp_path / "stock" / "suspend_d").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(
            {
                "ts_code": ["000003.SZ"],
                "trade_date": [trade_date],
                "suspend_timing": [None],
                "suspend_type": ["S"],
            }
        ),
    )
    DailyPartitionStore(tmp_path / "stock" / "stk_limit").write(
        trade_date.strftime("%Y%m%d"),
        pd.DataFrame(
            {
                "trade_date": [trade_date] * len(codes),
                "ts_code": codes,
                "pre_close": [10.0] * len(codes),
                "up_limit": [12.0] * len(codes),
                "down_limit": [8.0] * len(codes),
            }
        ),
    )

    detail = build_universe_detail(tmp_path, trade_date).set_index("ts_code")

    assert bool(detail.loc["000001.SZ", "in_trade_base"]) is True
    assert bool(detail.loc["000002.SZ", "in_research_base"]) is False
    assert bool(detail.loc["000003.SZ", "in_research_base"]) is True
    assert bool(detail.loc["000003.SZ", "in_trade_base"]) is False
    assert bool(detail.loc["000004.SZ", "in_trade_base"]) is False
    assert bool(detail.loc["000005.SZ", "in_research_base"]) is False
    assert bool(detail.loc["000007.SZ", "in_trade_base"]) is False


def test_build_universes_writes_index_intersections(tmp_path):
    trade_date = date(2024, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, trade_date))
    for offset in range(20):
        day = trade_date - timedelta(days=19 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(day.strftime("%Y%m%d"), _daily(codes, day))

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, trade_date, codes)
    _write_index_weights(
        tmp_path,
        trade_date,
        {index_code: ["000001.SZ", "000002.SZ"] for index_code in INDEX_CODES},
    )

    counts = build_universes(tmp_path, trade_date)

    assert counts["univ_trade_mainboard"] == 19
    assert counts["univ_trade_hs300"] == 1
    hs300 = pd.read_parquet(
        tmp_path / "stock" / "universe" / "name=univ_trade_hs300" / "date=20240130" / "data.parquet"
    )
    assert hs300["ts_code"].tolist() == ["000002.SZ"]


def test_build_universes_writes_mainboard_trade_universe(tmp_path):
    trade_date = date(2024, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    market_by_code = {
        "000002.SZ": "创业板",
    }
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(
        _basic_with_market_exchange(codes, trade_date, market_by_code)
    )
    for offset in range(20):
        day = trade_date - timedelta(days=19 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"), _daily(codes, day)
        )

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, trade_date, codes)
    _write_index_weights(
        tmp_path,
        trade_date,
        {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
    )

    counts = build_universes(tmp_path, trade_date)

    assert counts["univ_trade_base"] == 19
    assert counts["univ_trade_mainboard"] == 18
    mainboard = pd.read_parquet(
        tmp_path / "stock" / "universe" / "name=univ_trade_mainboard" / "date=20240130" / "data.parquet"
    )
    assert mainboard["universe"].unique().tolist() == ["univ_trade_mainboard"]
    assert sorted(mainboard["ts_code"].tolist()) == sorted(
        code for code in codes if code not in {"000001.SZ", "000002.SZ"}
    )


def test_build_universes_mainboard_requires_sse_or_szse(tmp_path):
    trade_date = date(2024, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    exchange_by_code = {
        "000003.SZ": "BSE",
    }
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(
        _basic_with_market_exchange(codes, trade_date, exchange_by_code=exchange_by_code)
    )
    for offset in range(20):
        day = trade_date - timedelta(days=19 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"), _daily(codes, day)
        )

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, trade_date, codes)
    _write_index_weights(
        tmp_path,
        trade_date,
        {index_code: ["000003.SZ"] for index_code in INDEX_CODES},
    )

    counts = build_universes(tmp_path, trade_date)

    assert counts["univ_trade_base"] == 19
    assert counts["univ_trade_mainboard"] == 18
    mainboard = pd.read_parquet(
        tmp_path / "stock" / "universe" / "name=univ_trade_mainboard" / "date=20240130" / "data.parquet"
    )
    assert "000003.SZ" not in set(mainboard["ts_code"])


def test_build_universes_range_skips_existing_partitions(tmp_path):
    first_date = date(2024, 1, 30)
    second_date = date(2024, 1, 31)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, first_date))
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE", "SSE"],
                "cal_date": [first_date, second_date],
                "is_open": [True, True],
                "pretrade_date": [date(2024, 1, 29), first_date],
            }
        ),
    )

    for offset in range(21):
        day = second_date - timedelta(days=20 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(day.strftime("%Y%m%d"), _daily(codes, day))

    for trade_date in [first_date, second_date]:
        DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
            trade_date.strftime("%Y%m%d"),
            _daily_basic(codes, trade_date, list(range(1, 21))),
        )
        _write_default_status_tables(tmp_path, trade_date, codes)
        _write_index_weights(
            tmp_path,
            trade_date,
            {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
        )

    build_universes(tmp_path, first_date)
    summary = build_universes_range(tmp_path, first_date, second_date)

    assert summary["trading_days"] == 2
    assert summary["built_days"] == 1
    assert summary["skipped_days"] == 1
    assert (
        tmp_path
        / "stock"
        / "universe"
        / "name=univ_trade_mainboard"
        / "date=20240131"
        / "data.parquet"
    ).exists()


def test_build_universes_range_logs_progress(tmp_path):
    start = date(2024, 1, 1)
    days = [start + timedelta(days=i) for i in range(51)]
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE"] * len(days),
                "cal_date": days,
                "is_open": [True] * len(days),
                "pretrade_date": [None] * len(days),
            }
        ),
    )
    for trade_date in days:
        for name in ALL_UNIVERSE_NAMES:
            out = pd.DataFrame(
                {
                    "trade_date": [trade_date],
                    "universe": [name],
                    "ts_code": ["000001.SZ"],
                }
            )
            write_universe(tmp_path, name, trade_date, out)

    with patch("zer0share.universe.logger.info") as mock_info:
        summary = build_universes_range(tmp_path, days[0], days[-1])

    messages = [call.args[0] for call in mock_info.call_args_list]
    assert summary["built_days"] == 0
    assert summary["skipped_days"] == 51
    assert any("build_universe 同步开始" in message for message in messages)
    assert any("build_universe 同步进度: 50/51 (98.0%)" in message for message in messages)
    assert any("build_universe 同步进度: 51/51 (100.0%)" in message for message in messages)
    assert any("build_universe 同步完成" in message for message in messages)


def test_build_universes_range_defaults_end_to_latest_complete_source_date(tmp_path):
    complete_date = date(2024, 1, 30)
    incomplete_date = date(2024, 1, 31)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, complete_date))
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE", "SSE"],
                "cal_date": [complete_date, incomplete_date],
                "is_open": [True, True],
                "pretrade_date": [date(2024, 1, 29), complete_date],
            }
        ),
    )
    for offset in range(20):
        day = complete_date - timedelta(days=19 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(day.strftime("%Y%m%d"), _daily(codes, day))
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(incomplete_date.strftime("%Y%m%d"), _daily(codes, incomplete_date))

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        complete_date.strftime("%Y%m%d"),
        _daily_basic(codes, complete_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, complete_date, codes)
    _write_index_weights(
        tmp_path,
        complete_date,
        {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
    )

    summary = build_universes_range(tmp_path, start_date=complete_date)

    assert summary["end_date"] == complete_date
    assert summary["trading_days"] == 1
    assert summary["built_days"] == 1
    assert not (
        tmp_path
        / "stock"
        / "universe"
        / "name=univ_trade_mainboard"
        / "date=20240131"
        / "data.parquet"
    ).exists()


def test_build_universes_range_defaults_start_after_latest_complete_universe(tmp_path):
    complete_date = date(2024, 1, 30)
    next_date = date(2024, 1, 31)
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE", "SSE"],
                "cal_date": [complete_date, next_date],
                "is_open": [True, True],
                "pretrade_date": [date(2024, 1, 29), complete_date],
            }
        ),
    )
    for table_name in ["daily_kline", "daily_basic", "stock_st", "suspend_d", "stk_limit"]:
        for trade_date in [complete_date, next_date]:
            DailyPartitionStore(tmp_path / "stock" / table_name).write(
                trade_date.strftime("%Y%m%d"),
                pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [trade_date]}),
            )
    for trade_date in [complete_date, next_date]:
        for name in ALL_UNIVERSE_NAMES:
            write_universe(
                tmp_path,
                name,
                trade_date,
                pd.DataFrame(
                    {
                        "trade_date": [trade_date],
                        "universe": [name],
                        "ts_code": ["000001.SZ"],
                    }
                ),
            )

    with patch("zer0share.universe.logger.info") as mock_info:
        summary = build_universes_range(tmp_path)

    assert summary["trading_days"] == 0
    assert summary["built_days"] == 0
    assert summary["skipped_days"] == 0
    assert any("已是最新" in call.args[0] for call in mock_info.call_args_list)

def test_build_universes_raises_when_base_universe_is_empty(tmp_path):
    trade_date = date(2024, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, trade_date))

    for offset in range(19):
        day = trade_date - timedelta(days=18 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"),
            _daily(codes, day),
        )

    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, trade_date, codes)
    _write_index_weights(
        tmp_path,
        trade_date,
        {index_code: ["000001.SZ"] for index_code in INDEX_CODES},
    )

    with pytest.raises(RuntimeError, match="empty base universe"):
        build_universes(tmp_path, trade_date)

    assert not (
        tmp_path
        / "stock"
        / "universe"
        / "name=univ_trade_base"
        / "date=20240130"
        / "data.parquet"
    ).exists()



def test_build_universes_range_rebuilds_zero_row_partitions(tmp_path):
    first_date = date(2024, 1, 30)
    second_date = date(2024, 1, 31)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, first_date))
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE", "SSE"],
                "cal_date": [first_date, second_date],
                "is_open": [True, True],
                "pretrade_date": [date(2024, 1, 29), first_date],
            }
        ),
    )

    for offset in range(21):
        day = second_date - timedelta(days=20 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"),
            _daily(codes, day),
        )

    for trade_date in [first_date, second_date]:
        DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
            trade_date.strftime("%Y%m%d"),
            _daily_basic(codes, trade_date, list(range(1, 21))),
        )
        _write_default_status_tables(tmp_path, trade_date, codes)
        _write_index_weights(
            tmp_path,
            trade_date,
            {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
        )

    empty_partition = pd.DataFrame(columns=["trade_date", "universe", "ts_code"])
    for name in ALL_UNIVERSE_NAMES:
        write_universe(tmp_path, name, first_date, empty_partition)

    summary = build_universes_range(tmp_path, first_date, second_date)

    assert summary["built_days"] == 2
    assert summary["skipped_days"] == 0
    rebuilt = pd.read_parquet(
        tmp_path / "stock" / "universe" / "name=univ_trade_base" / "date=20240130" / "data.parquet"
    )
    assert len(rebuilt) == 19



def test_build_universes_range_defaults_start_after_latest_nonempty_universe(tmp_path):
    complete_date = date(2024, 1, 30)
    next_date = date(2024, 1, 31)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(_basic(codes, complete_date))
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE", "SSE"],
                "cal_date": [complete_date, next_date],
                "is_open": [True, True],
                "pretrade_date": [date(2024, 1, 29), complete_date],
            }
        ),
    )
    for offset in range(21):
        day = next_date - timedelta(days=20 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"),
            _daily(codes, day),
        )
    for trade_date in [complete_date, next_date]:
        DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
            trade_date.strftime("%Y%m%d"),
            _daily_basic(codes, trade_date, list(range(1, 21))),
        )
        _write_default_status_tables(tmp_path, trade_date, codes)
        _write_index_weights(
            tmp_path,
            trade_date,
            {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
        )

    build_universes(tmp_path, complete_date)
    empty_partition = pd.DataFrame(columns=["trade_date", "universe", "ts_code"])
    for name in ALL_UNIVERSE_NAMES:
        write_universe(tmp_path, name, next_date, empty_partition)

    summary = build_universes_range(tmp_path)

    assert summary["trading_days"] == 1
    assert summary["built_days"] == 1
    assert summary["skipped_days"] == 0


def test_historical_build_uses_unified_status_and_writes_empty_pre_index_partitions(tmp_path):
    trade_date = date(2009, 1, 30)
    codes = [f"{i:06d}.SZ" for i in range(1, 21)]
    SnapshotStore(tmp_path / "stock" / "basic" / "data.parquet").write(
        _basic(codes, trade_date)
    )
    for offset in range(20):
        day = trade_date - timedelta(days=19 - offset)
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(
            day.strftime("%Y%m%d"), _daily(codes, day)
        )
    DailyPartitionStore(tmp_path / "stock" / "daily_basic").write(
        trade_date.strftime("%Y%m%d"),
        _daily_basic(codes, trade_date, list(range(1, 21))),
    )
    _write_default_status_tables(tmp_path, trade_date, codes)
    _write_index_weights(
        tmp_path,
        date(2014, 10, 31),
        {index_code: ["000002.SZ"] for index_code in INDEX_CODES},
    )
    status = pd.DataFrame(
        {
            "trade_date": [trade_date] * len(codes),
            "ts_code": codes,
            "is_st": [False] * 8 + [True, None] + [False] * 10,
            "st_quality": ["official_gap_fallback"] * len(codes),
        }
    )

    with patch("zer0share.universe.stock_query.stock_status_daily", return_value=status):
        report = build_universes(
            tmp_path, trade_date, return_report=True, historical_backfill=True
        )
        build_universes(tmp_path, trade_date, historical_backfill=True)

    assert report["diagnostics"]["excluded_st"] == 1
    assert report["diagnostics"]["excluded_unknown_st"] == 1
    assert all(
        report["index_status"][name]["status"] == "not_effective"
        for name in ["univ_trade_hs300", "univ_trade_zz500", "univ_trade_zz1000"]
    )
    for name in ["univ_trade_hs300", "univ_trade_zz500", "univ_trade_zz1000"]:
        path = (
            tmp_path / "stock" / "universe" / f"name={name}"
            / "date=20090130" / "data.parquet"
        )
        assert path.exists()
        assert pd.read_parquet(path).empty

    write_universe(
        tmp_path,
        "univ_research_base",
        trade_date,
        pd.DataFrame(
            {"trade_date": [trade_date], "universe": ["univ_research_base"], "ts_code": ["999999.SZ"]}
        ),
    )
    with patch("zer0share.universe.stock_query.stock_status_daily", return_value=status):
        with pytest.raises(RuntimeError, match="historical universe partition conflict"):
            build_universes(tmp_path, trade_date, historical_backfill=True)
