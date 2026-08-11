"""Runtime validation and lookup for the approved stock-status coverage ledger."""

from __future__ import annotations

import json
from pathlib import Path
from collections.abc import Iterable


LEDGER_RELATIVE_PATH = Path("stock") / "stock_status_coverage.json"
DATE_FORMAT_LENGTH = 8
APPROVED_REPORT_SHA256 = "1CF43C30A6B558EECEEDC9D3C563FEB62115BE0225172BFEFF8C68118353BDDD"
APPROVED_RECONSTRUCTION_SCRIPT_SHA256 = "152BCE15E396BD3051A22FD61CF71E105385EA0610A45E185FFD4E19930158B5"
APPROVED_UNPROVEN_BEFORE = "20160808"
APPROVED_OFFICIAL_PROVEN_START = "20160809"
APPROVED_OFFICIAL_PROVEN_END = "20260807"
APPROVED_HOLE_DAYS = (
    "20160810", "20160819", "20160922", "20161010", "20161205",
    "20170117", "20170623", "20190401", "20191024", "20191104", "20191128",
    "20200102", "20200220", "20200225", "20200316", "20200423", "20200618",
    "20200708", "20200720", "20200803", "20200804", "20200824", "20201120",
    "20210129", "20210316",
)


def _valid_date(value: object) -> bool:
    return isinstance(value, str) and len(value) == DATE_FORMAT_LENGTH and value.isdigit()


def load_stock_status_coverage(data_dir: Path) -> dict[str, object]:
    path = data_dir / LEDGER_RELATIVE_PATH
    if not path.is_file():
        raise FileNotFoundError(f"stock-status coverage ledger missing: {path}")
    try:
        ledger = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"stock-status coverage ledger unreadable: {path}") from exc
    if not isinstance(ledger, dict) or ledger.get("ledger_version") != 1:
        raise ValueError("stock-status coverage ledger version is unsupported")
    rules = ledger.get("rules")
    source = ledger.get("source")
    holes = ledger.get("official_hole_days")
    if not isinstance(rules, dict) or not isinstance(source, dict) or not isinstance(holes, list):
        raise ValueError("stock-status coverage ledger has incomplete sections")
    required_rules = {
        "unproven_before",
        "official_proven_start",
        "official_proven_end",
        "official_hole_days_are_unproven",
    }
    if required_rules - set(rules):
        raise ValueError("stock-status coverage ledger rules are incomplete")
    if not all(_valid_date(rules[key]) for key in ("unproven_before", "official_proven_start", "official_proven_end")):
        raise ValueError("stock-status coverage ledger has invalid rule dates")
    if (
        rules["official_proven_start"] != APPROVED_OFFICIAL_PROVEN_START
        or rules["official_proven_end"] != APPROVED_OFFICIAL_PROVEN_END
        or rules["unproven_before"] != APPROVED_UNPROVEN_BEFORE
    ):
        raise ValueError("stock-status coverage ledger violates the approved boundary")
    if not isinstance(rules["official_hole_days_are_unproven"], bool) or not rules["official_hole_days_are_unproven"]:
        raise ValueError("stock-status coverage ledger must mark hole days as unproven")
    if tuple(holes) != APPROVED_HOLE_DAYS:
        raise ValueError("stock-status coverage ledger must contain exactly 25 sorted unique hole days")
    if not all(_valid_date(day) for day in holes):
        raise ValueError("stock-status coverage ledger has invalid hole dates")
    if not all(rules["official_proven_start"] <= day <= rules["official_proven_end"] for day in holes):
        raise ValueError("stock-status coverage ledger hole lies outside the official range")
    required_source = {"report_path", "report_sha256", "reconstruction_script_path", "reconstruction_script_sha256", "semantics"}
    if required_source - set(source) or not isinstance(source["semantics"], str) or not source["semantics"]:
        raise ValueError("stock-status coverage ledger provenance is incomplete")
    for key in ("report_sha256", "reconstruction_script_sha256"):
        value = source[key]
        if not isinstance(value, str) or len(value) != 64 or any(char not in "0123456789ABCDEFabcdef" for char in value):
            raise ValueError(f"stock-status coverage ledger has invalid {key}")
    if source["report_sha256"].upper() != APPROVED_REPORT_SHA256:
        raise ValueError("stock-status coverage ledger report hash is not approved")
    if source["reconstruction_script_sha256"].upper() != APPROVED_RECONSTRUCTION_SCRIPT_SHA256:
        raise ValueError("stock-status coverage ledger reconstruction hash is not approved")
    return ledger


def official_coverage_dates(
    ledger: dict[str, object],
    dates: Iterable[str],
) -> list[str]:
    # The runtime ledger intentionally stores a date rule, not a discovered
    # non-empty stock_st heuristic. The caller supplies the trading-date keys.
    return sorted({day for day in dates if is_official_covered(ledger, day)})


def is_official_covered(ledger: dict[str, object], trade_date: str) -> bool:
    rules = ledger["rules"]
    return (
        rules["official_proven_start"] <= trade_date <= rules["official_proven_end"]
        and trade_date not in set(ledger["official_hole_days"])
    )
