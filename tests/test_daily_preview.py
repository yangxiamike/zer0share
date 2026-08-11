from pathlib import Path

import pandas as pd
import pytest

from zer0share.daily_preview import PublishedReleaseInspector


class FakePublishedPro:
    release_version = "v1"
    data_version = "data-v1"

    def __init__(self, data_dir: Path, *, open_day: bool = True):
        self.data_dir = data_dir
        self.open_day = open_day

    def trade_cal(self, **kwargs):
        return pd.DataFrame(
            {"cal_date": [kwargs["start_date"]], "is_open": [int(self.open_day)]}
        )


def test_inspector_reports_only_missing_required_partitions(tmp_path):
    existing = tmp_path / "stock" / "daily_kline" / "date=20260810"
    existing.mkdir(parents=True)
    (existing / "data.parquet").write_bytes(b"present")
    inspector = PublishedReleaseInspector(FakePublishedPro(tmp_path))

    gaps = inspector.discover_gaps("20260810")

    assert len(gaps) == 5
    assert "stock_daily_kline" not in {gap["dataset_id"] for gap in gaps}
    assert inspector.is_trade_day("20260810") is True


def test_inspector_rejects_unpublished_local_data(tmp_path):
    pro = FakePublishedPro(tmp_path)
    pro.release_version = None
    with pytest.raises(ValueError, match="published tacolake release"):
        PublishedReleaseInspector(pro)
