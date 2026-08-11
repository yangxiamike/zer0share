from datetime import date

import pandas as pd
import pytest

from zer0share.api import LocalPro
from zer0share.security_code_resolution import resolve_stk_limit_codes
from zer0share.storage import DailyPartitionStore


def _limits(trade_date: date, codes: list[str]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": [trade_date.strftime("%Y%m%d")] * len(codes),
            "ts_code": codes,
            "pre_close": [10.0] * len(codes),
            "up_limit": [11.0] * len(codes),
            "down_limit": [9.0] * len(codes),
        }
    )


def test_research_query_maps_legacy_code_and_preserves_source(tmp_path):
    old_day = date(2019, 12, 13)
    new_day = date(2019, 12, 16)
    store = DailyPartitionStore(tmp_path / "stock" / "stk_limit")
    store.write("20191213", _limits(old_day, ["000043.SZ"]))
    store.write("20191216", _limits(new_day, ["001914.SZ"]))

    pro = LocalPro(tmp_path)
    result = pro.stk_limit_research(
        ts_code="001914.SZ", start_date="20191213", end_date="20191216"
    )

    assert result["ts_code"].tolist() == ["001914.SZ", "001914.SZ"]
    assert result["source_ts_code"].tolist() == ["000043.SZ", "001914.SZ"]
    assert result["code_resolution_quality"].tolist() == [
        "historical_code_alias", "canonical_code"
    ]
    assert len(result[["trade_date", "ts_code"]].drop_duplicates()) == 2


def test_legacy_raw_query_semantics_remain_unchanged(tmp_path):
    store = DailyPartitionStore(tmp_path / "stock" / "stk_limit")
    store.write("20191213", _limits(date(2019, 12, 13), ["000043.SZ"]))

    raw = LocalPro(tmp_path).stk_limit(trade_date="20191213")

    assert raw["ts_code"].tolist() == ["000043.SZ"]
    assert "source_ts_code" not in raw.columns


def test_resolution_rejects_out_of_window_source():
    raw = _limits(date(2019, 12, 16), ["000043.SZ"])
    with pytest.raises(ValueError, match="outside approved effective window"):
        resolve_stk_limit_codes(raw)


def test_resolution_rejects_duplicate_canonical_stock_date():
    raw = _limits(date(2020, 1, 2), ["000001.SZ", "000001.SZ"])
    with pytest.raises(ValueError, match="canonical-code conflict"):
        resolve_stk_limit_codes(raw)


def test_research_query_applies_fields_offset_and_limit_after_resolution(tmp_path):
    store = DailyPartitionStore(tmp_path / "stock" / "stk_limit")
    store.write("20191213", _limits(date(2019, 12, 13), ["000043.SZ"]))
    store.write("20191216", _limits(date(2019, 12, 16), ["001914.SZ"]))

    result = LocalPro(tmp_path).stk_limit_research(
        ts_code="001914.SZ",
        start_date="20191213",
        end_date="20191216",
        fields="trade_date,ts_code,source_ts_code",
        offset=1,
        limit=1,
    )

    assert result[["ts_code", "source_ts_code"]].to_dict("records") == [
        {"ts_code": "001914.SZ", "source_ts_code": "001914.SZ"}
    ]
