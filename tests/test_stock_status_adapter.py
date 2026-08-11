import datetime as dt
import importlib.util
import json
import shutil
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from zer0share.api import LocalPro
from zer0share.storage import DailyPartitionStore
from zer0share.stock_status_coverage import load_stock_status_coverage
import zer0share.stock_status_integrity as stock_status_integrity
from zer0share.stock_status_integrity import write_stock_status_official_integrity


IMPORTER_PATH = Path(__file__).parents[1] / "scripts" / "import_stock_status_vendor.py"
AUDIT_PATH = Path(__file__).parents[1] / "scripts" / "audit_stock_status_vendor.py"


def _importer_module():
    spec = importlib.util.spec_from_file_location("stock_status_vendor_importer", IMPORTER_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _audit_module():
    spec = importlib.util.spec_from_file_location("stock_status_vendor_auditor", AUDIT_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _write_source(path: Path, *, dates=None, codes=None, is_st=None) -> None:
    module = _importer_module()
    dates = dates or [dt.datetime(2024, 1, 2), dt.datetime(2024, 1, 3)]
    codes = codes or ["000001.SZ", "000002.SZ"]
    is_st = is_st or [0, 1]
    n = len(dates)
    type_map = {
        "double": pa.float64(),
        "large_string": pa.large_string(),
        "int64": pa.int64(),
        "timestamp[ns]": pa.timestamp("ns"),
    }
    columns = {}
    for name in module.SOURCE_COLUMNS:
        if name == "trade_date":
            columns[name] = pa.array(dates, type=type_map[module.SOURCE_TYPES[name]])
        elif name == "ts_code":
            columns[name] = pa.array(codes, type=type_map[module.SOURCE_TYPES[name]])
        elif name == "is_st":
            columns[name] = pa.array(is_st, type=type_map[module.SOURCE_TYPES[name]])
        else:
            columns[name] = pa.array([None] * n, type=type_map[module.SOURCE_TYPES[name]])
    pq.write_table(pa.table(columns), path)


def _patch_frozen_stats(monkeypatch, module, *, rows=2, dates=2, codes=2, is_st_true=1, min_date="20240102", max_date="20240103"):
    for name, value in {
        "EXPECTED_ROWS": rows,
        "EXPECTED_DATES": dates,
        "EXPECTED_CODES": codes,
        "EXPECTED_IS_ST_TRUE": is_st_true,
        "EXPECTED_MIN_DATE": min_date,
        "EXPECTED_MAX_DATE": max_date,
    }.items():
        monkeypatch.setattr(module, name, value)


def _patch_approved_source(monkeypatch, module, source: Path) -> None:
    monkeypatch.setattr(module, "APPROVED_SOURCE_SHA256", module.sha256_file(source))


def _target_kwargs(root: Path) -> dict[str, Path]:
    target = root / "data" / "stock" / "stock_status_vendor"
    return {"repository_root": root, "allowed_target": target}


def _write_vendor(root: Path, frame: pd.DataFrame) -> None:
    frame = frame.copy()
    frame["_year"] = frame["trade_date"].astype(str).str[:4]
    for year, partition in frame.groupby("_year", sort=True):
        out = root / "stock" / "stock_status_vendor" / f"year={year}" / "data.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(partition.drop(columns=["_year"]), preserve_index=False),
            out,
        )
    ledger = Path(__file__).parents[1] / "data" / "stock" / "stock_status_coverage.json"
    target_ledger = root / "stock" / "stock_status_coverage.json"
    target_ledger.parent.mkdir(parents=True, exist_ok=True)
    target_ledger.write_text(ledger.read_text(encoding="utf-8"), encoding="utf-8")


def _daily_frame(date: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "000002.SZ"],
            "trade_date": [date, date],
            "open": [1.0, 1.0],
            "high": [1.0, 1.0],
            "low": [1.0, 1.0],
            "close": [1.0, 1.0],
            "pre_close": [1.0, 1.0],
            "change": [0.0, 0.0],
            "pct_chg": [0.0, 0.0],
            "vol": [1.0, 1.0],
            "amount": [1.0, 1.0],
        }
    )


def _write_integrity(data_dir: Path) -> None:
    write_stock_status_official_integrity(data_dir)


def test_vendor_raw_query_is_three_columns_and_pushes_filters(tmp_path):
    _write_vendor(
        tmp_path,
        pd.DataFrame(
            {
                "trade_date": ["20240102", "20240103", "20240103"],
                "ts_code": ["000001.SZ", "000001.SZ", "000002.SZ"],
                "is_st": [True, False, True],
            }
        ),
    )
    result = LocalPro(tmp_path).stock_status_vendor(
        start_date="20240103",
        end_date="20240103",
        ts_code="000002.SZ",
        fields="trade_date,ts_code,is_st",
    )
    assert result.to_dict("records") == [
        {"trade_date": "20240103", "ts_code": "000002.SZ", "is_st": True}
    ]
    with pytest.raises(ValueError, match="unknown fields"):
        LocalPro(tmp_path).stock_status_vendor(fields="trade_date,open")


def test_stock_status_daily_official_wins_vendor_and_gap_falls_back(tmp_path):
    for date in ("20160809", "20160810"):
        DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(date, _daily_frame(date))
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        "20160809",
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "name": ["ST one"],
                "trade_date": ["20160809"],
                "type": ["ST"],
                "type_name": ["risk"],
            }
        ),
    )
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        "20160810",
        pd.DataFrame(columns=["ts_code", "name", "trade_date", "type", "type_name"]),
    )
    _write_vendor(
        tmp_path,
        pd.DataFrame(
            {
                "trade_date": ["20160809", "20160810"],
                "ts_code": ["000001.SZ", "000001.SZ"],
                "is_st": [False, True],
            }
        ),
    )
    _write_integrity(tmp_path)

    result = LocalPro(tmp_path).stock_status_daily(
        start_date="20160809",
        end_date="20160810",
        fields="trade_date,ts_code,is_st,st_source,st_quality",
    )
    rows = result.set_index(["trade_date", "ts_code"])
    assert bool(rows.loc[("20160809", "000001.SZ"), "is_st"])
    assert rows.loc[("20160809", "000001.SZ"), "st_source"] == "zer0share_stock_st"
    assert bool(rows.loc[("20160810", "000001.SZ"), "is_st"])
    assert rows.loc[("20160810", "000001.SZ"), "st_quality"] == "official_gap_fallback"
    assert pd.isna(rows.loc[("20160810", "000002.SZ"), "is_st"])
    assert rows.loc[("20160810", "000002.SZ"), "st_source"] == "unknown"


def test_stock_status_daily_early_official_rows_are_not_coverage_proof(tmp_path):
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write("20100104", _daily_frame("20100104"))
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        "20100104",
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "name": ["ST one"],
                "trade_date": ["20100104"],
                "type": ["ST"],
                "type_name": ["risk"],
            }
        ),
    )
    _write_vendor(
        tmp_path,
        pd.DataFrame(
            {"trade_date": ["20100104"], "ts_code": ["000001.SZ"], "is_st": [False]}
        ),
    )
    result = LocalPro(tmp_path).stock_status_daily(
        trade_date="20100104",
        fields="trade_date,ts_code,is_st,st_source,st_quality",
    )
    row = result.set_index(["trade_date", "ts_code"]).loc[("20100104", "000001.SZ")]
    assert not bool(row["is_st"])
    assert row["st_source"] == "vendor_stock_status"
    assert row["st_quality"] == "official_gap_fallback"


def test_stock_status_daily_dispatch_and_old_stock_st_semantics_remain(tmp_path):
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write("20240102", _daily_frame("20240102"))
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        "20240102",
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "name": ["ST one"],
                "trade_date": ["20240102"],
                "type": ["ST"],
                "type_name": ["risk"],
            }
        ),
    )
    _write_vendor(
        tmp_path,
        pd.DataFrame(
            {"trade_date": ["20240102"], "ts_code": ["000001.SZ"], "is_st": [True]}
        ),
    )
    _write_integrity(tmp_path)
    pro = LocalPro(tmp_path)
    assert pro.query("stock_status_daily", trade_date="20240102").shape[0] == 2
    assert pro.stock_st(trade_date="20240102").columns.tolist() == [
        "ts_code", "name", "trade_date", "type", "type_name"
    ]


def test_stock_status_daily_requires_a_valid_coverage_ledger(tmp_path):
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write("20240102", _daily_frame("20240102"))
    with pytest.raises(FileNotFoundError, match="coverage ledger missing"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")
    ledger = tmp_path / "stock" / "stock_status_coverage.json"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="ledger version"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


@pytest.mark.parametrize("official_end", ["20260806", "20991231"])
def test_coverage_ledger_rejects_shortened_or_extended_approved_end(tmp_path, official_end):
    source = Path(__file__).parents[1] / "data" / "stock" / "stock_status_coverage.json"
    ledger = json.loads(source.read_text(encoding="utf-8"))
    ledger["rules"]["official_proven_end"] = official_end
    target = tmp_path / "stock" / "stock_status_coverage.json"
    target.parent.mkdir(parents=True)
    target.write_text(json.dumps(ledger), encoding="utf-8")
    with pytest.raises(ValueError, match="approved boundary"):
        load_stock_status_coverage(tmp_path)


def _covered_status_fixture(tmp_path: Path, *, official_codes=None) -> Path:
    trade_date = "20240102"
    DailyPartitionStore(tmp_path / "stock" / "daily_kline").write(trade_date, _daily_frame(trade_date))
    codes = official_codes or ["000001.SZ", "000002.SZ"]
    DailyPartitionStore(tmp_path / "stock" / "stock_st").write(
        trade_date,
        pd.DataFrame(
            {
                "ts_code": codes,
                "name": ["ST one"] * len(codes),
                "trade_date": [trade_date] * len(codes),
                "type": ["ST"] * len(codes),
                "type_name": ["risk"] * len(codes),
            }
        ),
    )
    _write_vendor(
        tmp_path,
        pd.DataFrame({"trade_date": [trade_date], "ts_code": ["000001.SZ"], "is_st": [True]}),
    )
    _write_integrity(tmp_path)
    return tmp_path / "stock" / "stock_st" / f"date={trade_date}" / "data.parquet"


def test_stock_status_daily_fails_closed_when_covered_official_partition_is_missing(tmp_path):
    official = _covered_status_fixture(tmp_path)
    official.unlink()
    with pytest.raises(ValueError, match="integrity missing partition"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


@pytest.mark.parametrize("mutation", ["remove-row", "change-code"])
def test_stock_status_daily_fails_closed_when_covered_official_partition_drifts(tmp_path, mutation):
    official = _covered_status_fixture(tmp_path)
    frame = pq.read_table(official).to_pandas()
    if mutation == "remove-row":
        frame = frame.iloc[:-1].copy()
    else:
        frame.loc[0, "ts_code"] = "600000.SH"
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), official)
    expected = "row-count mismatch" if mutation == "remove-row" else "SHA-256 mismatch"
    with pytest.raises(ValueError, match=expected):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


def test_stock_status_daily_fails_closed_when_integrity_manifest_drifts(tmp_path):
    _covered_status_fixture(tmp_path)
    path = tmp_path / "stock" / "stock_status_official_integrity.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["partitions"][0]["rows"] += 1
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="manifest digest mismatch"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


def test_stock_status_daily_fails_closed_when_integrity_evidence_is_missing(tmp_path):
    _covered_status_fixture(tmp_path)
    (tmp_path / "stock" / "stock_status_official_integrity.json").unlink()
    with pytest.raises(FileNotFoundError, match="integrity manifest missing"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


def test_production_integrity_identity_rejects_rebaselined_manifest(tmp_path, monkeypatch):
    _covered_status_fixture(tmp_path)
    path = tmp_path / "stock" / "stock_status_official_integrity.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    approved_id = manifest["manifest_id"]
    monkeypatch.setattr(stock_status_integrity, "PRODUCTION_DATA_DIR", tmp_path.resolve())
    monkeypatch.setattr(stock_status_integrity, "APPROVED_PRODUCTION_MANIFEST_ID", approved_id)
    manifest["partitions"][0]["rows"] += 1
    body = {key: value for key, value in manifest.items() if key != "manifest_id"}
    manifest["manifest_id"] = stock_status_integrity._canonical_digest(body)
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="production manifest identity drifted"):
        LocalPro(tmp_path).stock_status_daily(trade_date="20240102")


def test_audit_uses_coverage_ledger_and_reports_raw_and_research_industry_scopes(tmp_path):
    audit = _audit_module()
    data_root = tmp_path / "data" / "stock"
    daily = data_root / "daily_kline" / "date=20240102" / "data.parquet"
    official = data_root / "stock_st" / "date=20240102" / "data.parquet"
    daily.parent.mkdir(parents=True)
    official.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pandas(_daily_frame("20240102"), preserve_index=False), daily)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "name": ["ST one"],
                    "trade_date": ["20240102"],
                    "type": ["ST"],
                    "type_name": ["risk"],
                }
            ),
            preserve_index=False,
        ),
        official,
    )
    vendor = data_root / "stock_status_vendor" / "year=2024" / "data.parquet"
    vendor.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "trade_date": ["20240102", "20240102"],
                    "ts_code": ["000001.SZ", "000002.SZ"],
                    "is_st": [True, False],
                }
            ),
            preserve_index=False,
        ),
        vendor,
    )
    ledger = Path(__file__).parents[1] / "data" / "stock" / "stock_status_coverage.json"
    (data_root / "stock_status_coverage.json").write_text(ledger.read_text(encoding="utf-8"), encoding="utf-8")
    _write_integrity(tmp_path / "data")
    industry = data_root / "industry" / "sw_member" / "data.parquet"
    industry.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "l1_code": ["801010.SI"],
                    "in_date": ["20200101"],
                    "out_date": [None],
                }
            ),
            preserve_index=False,
        ),
        industry,
    )

    result = audit.build_audits(tmp_path)
    assert result["summary"]["conflict_rows"] == 0
    report_dir = tmp_path / "docs" / "superpowers" / "reports" / "stock_status_vendor"
    payload = json.loads((report_dir / "coverage.json").read_text(encoding="utf-8"))
    assert payload["coverage_ledger"]["official_hole_days"] == 25
    assert payload["official_integrity"]["verified_dates"] == 1
    acceptance = (report_dir / "acceptance.md").read_text(encoding="utf-8")
    assert "禁止用“非空官方日”启发式推断" in acceptance
    assert "stock_status_coverage.json" in acceptance
    assert "2016-08-09" in acceptance and "2026-08-07" in acceptance
    assert "25 个空洞日" in acceptance
    assert "stock_status_official_integrity.json" in acceptance
    assert "不承担覆盖证明" in acceptance
    assert "unknown" in acceptance


def test_audit_fails_closed_when_official_integrity_drifts(tmp_path):
    audit = _audit_module()
    data_root = tmp_path / "data" / "stock"
    daily = data_root / "daily_kline" / "date=20240102" / "data.parquet"
    official = data_root / "stock_st" / "date=20240102" / "data.parquet"
    vendor = data_root / "stock_status_vendor" / "year=2024" / "data.parquet"
    for path in (daily, official, vendor):
        path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(_daily_frame("20240102"), preserve_index=False), daily)
    official_frame = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20240102"], "name": ["ST one"], "type": ["ST"], "type_name": ["risk"]}
    )
    pq.write_table(pa.Table.from_pandas(official_frame, preserve_index=False), official)
    vendor_frame = pd.DataFrame({"trade_date": ["20240102"], "ts_code": ["000001.SZ"], "is_st": [True]})
    pq.write_table(pa.Table.from_pandas(vendor_frame, preserve_index=False), vendor)
    ledger = Path(__file__).parents[1] / "data" / "stock" / "stock_status_coverage.json"
    (data_root / "stock_status_coverage.json").write_text(ledger.read_text(encoding="utf-8"), encoding="utf-8")
    _write_integrity(tmp_path / "data")
    official_frame.loc[0, "ts_code"] = "600000.SH"
    pq.write_table(pa.Table.from_pandas(official_frame, preserve_index=False), official)
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        audit.build_audits(tmp_path)


def test_importer_rejects_missing_source_and_non_isolated_target(tmp_path):
    module = _importer_module()
    source = tmp_path / "stock_daily.parquet"
    target = tmp_path / "data" / "stock" / "stock_status_vendor"

    with pytest.raises(FileNotFoundError, match="source parquet not found"):
        module.import_vendor(source, target, dry_run=True, **_target_kwargs(tmp_path))

    _write_source(source)
    external_same_name = tmp_path / "external" / "stock_status_vendor"
    with pytest.raises(ValueError, match="outside approved isolated path"):
        module.import_vendor(source, external_same_name, dry_run=True)
    official_target = tmp_path / "data" / "stock" / "stock_st"
    with pytest.raises(ValueError, match="outside repository root"):
        module.import_vendor(
            source,
            official_target,
            dry_run=True,
            repository_root=tmp_path,
            allowed_target=official_target,
        )


def test_importer_rejects_unapproved_source_sha256(tmp_path):
    module = _importer_module()
    source = tmp_path / "stock_daily.parquet"
    _write_source(source)
    with pytest.raises(ValueError, match="not the approved snapshot"):
        module.import_vendor(
            source,
            tmp_path / "data" / "stock" / "stock_status_vendor",
            dry_run=True,
            **_target_kwargs(tmp_path),
        )


def test_importer_rejects_schema_and_type_changes(tmp_path, monkeypatch):
    module = _importer_module()
    wrong_columns = tmp_path / "wrong-columns.parquet"
    pq.write_table(
        pa.table({"trade_date": pa.array([dt.datetime(2024, 1, 2)])}),
        wrong_columns,
    )
    _patch_approved_source(monkeypatch, module, wrong_columns)
    with pytest.raises(ValueError, match="source schema columns changed"):
        module._validate_source(wrong_columns)

    type_changed = tmp_path / "type-changed.parquet"
    _write_source(type_changed)
    table = pq.read_table(type_changed)
    table = table.set_column(
        table.schema.get_field_index("is_st"),
        "is_st",
        pa.array([True, False], type=pa.bool_()),
    )
    pq.write_table(table, type_changed)
    _patch_approved_source(monkeypatch, module, type_changed)
    with pytest.raises(ValueError, match="source schema types changed"):
        module._validate_source(type_changed)


def test_importer_rejects_invalid_is_st_duplicate_and_frozen_row_count(tmp_path, monkeypatch):
    module = _importer_module()

    invalid_is_st = tmp_path / "invalid-is-st.parquet"
    _write_source(invalid_is_st, is_st=[0, 2])
    _patch_approved_source(monkeypatch, module, invalid_is_st)
    _patch_frozen_stats(monkeypatch, module)
    with pytest.raises(ValueError, match="source frozen validation failed"):
        module._validate_source(invalid_is_st)

    duplicate_keys = tmp_path / "duplicate-keys.parquet"
    _write_source(
        duplicate_keys,
        dates=[dt.datetime(2024, 1, 2), dt.datetime(2024, 1, 2)],
        codes=["000001.SZ", "000001.SZ"],
        is_st=[0, 1],
    )
    _patch_approved_source(monkeypatch, module, duplicate_keys)
    _patch_frozen_stats(
        monkeypatch,
        module,
        dates=1,
        codes=1,
        min_date="20240102",
        max_date="20240102",
    )
    with pytest.raises(ValueError, match="source frozen validation failed"):
        module._validate_source(duplicate_keys)

    wrong_row_count = tmp_path / "wrong-row-count.parquet"
    _write_source(wrong_row_count)
    _patch_approved_source(monkeypatch, module, wrong_row_count)
    _patch_frozen_stats(monkeypatch, module, rows=3)
    with pytest.raises(ValueError, match="source frozen validation failed"):
        module._validate_source(wrong_row_count)


def test_importer_dry_run_writes_nothing(tmp_path, monkeypatch):
    module = _importer_module()
    source = tmp_path / "stock_daily.parquet"
    target = tmp_path / "data" / "stock" / "stock_status_vendor"
    _write_source(source)
    _patch_approved_source(monkeypatch, module, source)
    _patch_frozen_stats(monkeypatch, module)

    result = module.import_vendor(source, target, dry_run=True, **_target_kwargs(tmp_path))

    assert result["mode"] == "dry-run"
    assert result["writes"] == 0
    assert not target.exists()
    assert not list(target.parent.glob("stock_status_vendor.staging-*"))


def test_importer_same_manifest_reuses_and_different_manifest_refuses(tmp_path, monkeypatch):
    module = _importer_module()
    source = tmp_path / "stock_daily.parquet"
    target = tmp_path / "data" / "stock" / "stock_status_vendor"
    _write_source(source)
    _patch_approved_source(monkeypatch, module, source)
    _patch_frozen_stats(monkeypatch, module)
    stats = module._validate_source(source)
    manifest = module._manifest(stats)
    incomplete = tmp_path / "incomplete" / "data" / "stock" / "stock_status_vendor"
    incomplete.mkdir(parents=True)
    (incomplete / "_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="no complete partition inventory"):
        module.import_vendor(
            source,
            incomplete,
            dry_run=False,
            **_target_kwargs(tmp_path / "incomplete"),
        )

    target.parent.mkdir(parents=True)
    published = module.import_vendor(source, target, dry_run=False, **_target_kwargs(tmp_path))
    assert published["mode"] == "publish"
    reused = module.import_vendor(source, target, dry_run=False, **_target_kwargs(tmp_path))
    assert reused["mode"] == "reuse"
    assert reused["writes"] == 0

    (target / "_manifest.json").write_text(
        json.dumps({"manifest_id": "DIFFERENT"}),
        encoding="utf-8",
    )
    with pytest.raises(FileExistsError, match="manifest differs"):
        module.import_vendor(source, target, dry_run=False, **_target_kwargs(tmp_path))


def test_importer_reuse_rejects_missing_extra_and_tampered_partitions(tmp_path, monkeypatch):
    module = _importer_module()
    source = tmp_path / "stock_daily.parquet"
    _write_source(source)
    _patch_approved_source(monkeypatch, module, source)
    _patch_frozen_stats(monkeypatch, module)

    def publish(root: Path) -> Path:
        target = root / "data" / "stock" / "stock_status_vendor"
        target.parent.mkdir(parents=True)
        module.import_vendor(source, target, dry_run=False, **_target_kwargs(root))
        return target

    missing_root = tmp_path / "missing"
    missing_target = publish(missing_root)
    (missing_target / "year=2024" / "data.parquet").unlink()
    with pytest.raises(ValueError, match="published partition files differ"):
        module.import_vendor(source, missing_target, dry_run=False, **_target_kwargs(missing_root))

    extra_root = tmp_path / "extra"
    extra_target = publish(extra_root)
    extra_dir = extra_target / "year=2023"
    extra_dir.mkdir()
    shutil.copy2(extra_target / "year=2024" / "data.parquet", extra_dir / "data.parquet")
    with pytest.raises(ValueError, match="published partition directories differ"):
        module.import_vendor(source, extra_target, dry_run=False, **_target_kwargs(extra_root))

    tampered_root = tmp_path / "tampered"
    tampered_target = publish(tampered_root)
    tampered_file = tampered_target / "year=2024" / "data.parquet"
    tampered = pq.read_table(tampered_file)
    tampered = tampered.select(["trade_date", "ts_code", "is_st"])
    tampered = tampered.set_column(2, "is_st", pa.array([False, False], type=pa.bool_()))
    pq.write_table(tampered, tampered_file)
    with pytest.raises(ValueError, match="published SHA-256 mismatch"):
        module.import_vendor(source, tampered_target, dry_run=False, **_target_kwargs(tampered_root))
