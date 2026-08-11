import json
from pathlib import Path

import pandas as pd
import pytest

from zer0share.api import LocalPro, pro_api
from zer0share.tacolake_release import resolve_release


@pytest.mark.parametrize("release_id", ["..", "../escape", "a/b", "C:\\escape"])
def test_resolver_rejects_release_id_path_traversal(tmp_path, release_id):
    tmp_path.mkdir(exist_ok=True)
    with pytest.raises(ValueError, match="invalid release_id"):
        resolve_release(tmp_path, release_id=release_id)


def _write_release(tmp_path: Path, *, accepted=True):
    raw = tmp_path / "data" / "raw" / "a_share" / "source=zer0share" / "snapshot=v1"
    derived = tmp_path / "data" / "derived" / "a_share" / "universe_v1"
    (raw / "stock" / "basic").mkdir(parents=True)
    universe = derived / "legacy_trade_base_v1" / "date=20240102"
    universe.mkdir(parents=True)
    pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "symbol": ["000001"],
            "name": ["Test"],
            "area": ["SZ"],
            "industry": ["Bank"],
            "fullname": ["Test Co"],
            "enname": ["Test"],
            "cnspell": ["test"],
            "market": ["主板"],
            "exchange": ["SZSE"],
            "curr_type": ["CNY"],
            "list_status": ["L"],
            "list_date": ["19910403"],
            "delist_date": [None],
            "is_hs": ["S"],
            "act_name": [None],
            "act_ent_type": [None],
        }
    ).to_parquet(raw / "stock" / "basic" / "data.parquet", index=False)
    pd.DataFrame(
        {
            "trade_date": ["20240102"],
            "universe": ["univ_trade_base"],
            "ts_code": ["000001.SZ"],
        }
    ).to_parquet(universe / "data.parquet", index=False)
    release_base = tmp_path / "manifests" / "releases" / "a-share-daily-v1"
    release_dir = release_base / "20260811-v1"
    release_dir.mkdir(parents=True)
    validation = release_dir / "validation.json"
    validation.write_text(
        json.dumps(
            {
                "decision": "accepted" if accepted else "rejected",
                "release_version": "20260811-v1",
            }
        ),
        encoding="utf-8",
    )
    manifest = release_dir / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "manifest_type": "a_share_release",
                "release_id": "a-share-daily-v1",
                "release_version": "20260811-v1",
                "status": "verified",
                "contract_version": "1.0.0",
                "data_version": "zer0share-tacolake-v1@20260810",
                "raw_root": raw.relative_to(tmp_path).as_posix(),
                "derived_root": derived.relative_to(tmp_path).as_posix(),
                "validation_manifest": validation.relative_to(tmp_path).as_posix(),
            }
        ),
        encoding="utf-8",
    )
    (release_base / "active.json").write_text(
        json.dumps(
            {
                "manifest_type": "active_release_pointer",
                "release_id": "a-share-daily-v1",
                "release_version": "20260811-v1",
                "manifest": manifest.relative_to(tmp_path).as_posix(),
                "previous_manifest": None,
                "updated_at": "2026-08-11T00:00:00+08:00",
            }
        ),
        encoding="utf-8",
    )
    return raw, derived


def test_local_pro_reads_verified_tacolake_release(tmp_path):
    raw, derived = _write_release(tmp_path)

    pro = LocalPro.from_tacolake(tmp_path)

    assert pro.data_dir == raw
    assert pro.universe_dir == derived
    assert pro.release_version == "20260811-v1"
    assert pro.data_version == "zer0share-tacolake-v1@20260810"
    assert pro.stock_basic(fields="ts_code").to_dict("records") == [
        {"ts_code": "000001.SZ"}
    ]
    assert pro.universe(
        universe="legacy_trade_base_v1", trade_date="20240102"
    ).to_dict("records") == [
        {
            "trade_date": "20240102",
            "universe": "legacy_trade_base_v1",
            "ts_code": "000001.SZ",
        }
    ]


def test_explicit_version_does_not_use_active_pointer(tmp_path):
    _write_release(tmp_path)
    (tmp_path / "manifests" / "releases" / "a-share-daily-v1" / "active.json").unlink()

    pro = LocalPro.from_tacolake(tmp_path, release_version="20260811-v1")

    assert pro.release_version == "20260811-v1"


def test_rejected_or_missing_release_fails_closed(tmp_path):
    _write_release(tmp_path, accepted=False)
    with pytest.raises(ValueError, match="not accepted"):
        LocalPro.from_tacolake(tmp_path)

    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(FileNotFoundError, match="active release pointer"):
        LocalPro.from_tacolake(empty)


def test_pro_api_uses_optional_tacolake_config(tmp_path):
    _write_release(tmp_path)
    settings = tmp_path / "settings.toml"
    settings.write_text(
        f'''[tushare]\ntoken="x"\n[paths]\ndata_dir="legacy"\ndb_path="db"\nlog_path="log"\n[scheduler]\ndaily="18:00"\n[notifier]\nwecom_webhook_url=""\nenabled=false\n[tacolake]\nroot="{tmp_path.as_posix()}"\nrelease_version="20260811-v1"\n''',
        encoding="utf-8",
    )

    pro = pro_api(settings)

    assert pro.data_version == "zer0share-tacolake-v1@20260810"


def test_release_paths_cannot_escape_lake_root(tmp_path):
    _write_release(tmp_path)
    manifest = (
        tmp_path
        / "manifests"
        / "releases"
        / "a-share-daily-v1"
        / "20260811-v1"
        / "manifest.json"
    )
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    payload["raw_root"] = "../outside"
    manifest.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="escapes tacolake root"):
        LocalPro.from_tacolake(tmp_path)
