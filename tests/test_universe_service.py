import pandas as pd
import pytest

from zer0share.universe_service import UniverseService, UniverseSpec


class FakePro:
    data_version = "data-v1"
    universe_dir = None

    def __init__(self, root):
        self.data_dir = root
        for table in ("suspend_d", "stk_limit", "daily_basic"):
            path = root / "stock" / table / "date=20240102"
            path.mkdir(parents=True)
            (path / "data.parquet").touch()

    def trade_cal(self, **kwargs):
        dates = ["20240101", "20240102"]
        start = kwargs.get("start_date")
        end = kwargs.get("end_date")
        selected = [d for d in dates if (start is None or d >= start) and (end is None or d <= end)]
        return pd.DataFrame({"cal_date": selected})

    def stock_basic(self, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "300001.SZ", "600001.SH", "600002.SH"],
                "exchange": ["SZSE", "SZSE", "SSE", "SSE"],
                "list_date": ["20200101", "20200101", "20200101", "20200101"],
                "delist_date": [None, None, None, None],
            }
        )

    def daily(self, **kwargs):
        if kwargs.get("trade_date"):
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "300001.SZ", "600001.SH", "600002.SH"],
                    "trade_date": ["20240102"] * 4,
                    "high": [10.0, 10.0, 11.0, 8.0],
                    "low": [9.0, 9.0, 11.0, 7.0],
                    "close": [9.5, 9.5, 11.0, 7.5],
                    "amount": [20000.0] * 4,
                }
            )
        rows = []
        for date in ("20240101", "20240102"):
            for code in ("000001.SZ", "300001.SZ", "600001.SH", "600002.SH"):
                rows.append({"ts_code": code, "trade_date": date, "amount": 20000.0})
        return pd.DataFrame(rows)

    def stock_status_daily(self, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "300001.SZ", "600001.SH", "600002.SH"],
                "is_st": [False, False, False, None],
                "st_source": ["official", "official", "official", "unknown"],
                "st_quality": ["known", "known", "known", "unknown"],
            }
        )

    def suspend_d(self, **kwargs):
        return pd.DataFrame({"ts_code": ["300001.SZ"]})

    def stk_limit(self, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "300001.SZ", "600001.SH", "600002.SH"],
                "up_limit": [11.0, 11.0, 11.0, 9.0],
                "down_limit": [9.0, 9.0, 9.0, 7.0],
            }
        )

    def daily_basic(self, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "300001.SZ", "600001.SH", "600002.SH"],
                "total_mv": [100.0, 200.0, 300.0, 400.0],
            }
        )


def test_universe_spec_returns_membership_reasons_and_hashes(tmp_path):
    service = UniverseService(FakePro(tmp_path), code_version="test-code")
    spec = UniverseSpec(
        universe_id="research-flex-v1",
        rule_version="1.0.0",
        data_version="data-v1",
        min_listed_days=0,
        amount_window=2,
        boards=("MAINBOARD",),
    )

    result = service.as_of(spec, "20240102")

    assert result.membership["ts_code"].tolist() == ["000001.SZ"]
    reasons = result.decisions.set_index("ts_code")["reasons"].to_dict()
    assert reasons["300001.SZ"] == "board_excluded;suspended"
    assert reasons["600001.SH"] == "one_price_limit"
    assert reasons["600002.SH"] == "unknown_st"
    assert result.metadata["definition_hash"] == spec.definition_hash
    assert len(result.metadata["membership_hash"]) == 64
    assert result.metadata["code_version"] == "test-code"


def test_unknown_required_partition_fails_closed_per_stock(tmp_path):
    pro = FakePro(tmp_path)
    (tmp_path / "stock" / "suspend_d" / "date=20240102" / "data.parquet").unlink()
    spec = UniverseSpec(
        universe_id="x",
        rule_version="1",
        data_version="data-v1",
        min_listed_days=0,
        amount_window=2,
    )

    result = UniverseService(pro).as_of(spec, "20240102")

    assert result.membership.empty
    assert result.decisions["reasons"].str.contains("unknown_suspension").all()


def test_data_version_mismatch_and_unknown_policy_are_rejected(tmp_path):
    with pytest.raises(ValueError, match="unknown_policy"):
        UniverseSpec("x", "1", "data-v1", unknown_policy="include")
    spec = UniverseSpec("x", "1", "wrong", min_listed_days=0, amount_window=2)
    with pytest.raises(ValueError, match="data_version mismatch"):
        UniverseService(FakePro(tmp_path)).as_of(spec, "20240102")
