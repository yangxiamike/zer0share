"""Explicit, auditable security-code continuity rules for research reads."""

from __future__ import annotations

import pandas as pd


LEGACY_TS_CODE = "000043.SZ"
CANONICAL_TS_CODE = "001914.SZ"
LEGACY_LAST_DATE = "20191213"
CANONICAL_FIRST_DATE = "20191216"


def source_codes_for_research(ts_code) -> list[str] | None:
    """Expand canonical filters to the physical codes needed by the raw table."""
    if ts_code is None:
        return None
    values = (
        [item.strip() for item in ts_code.split(",") if item.strip()]
        if isinstance(ts_code, str)
        else [str(item).strip() for item in ts_code if str(item).strip()]
    )
    expanded: list[str] = []
    for value in values:
        if value in {CANONICAL_TS_CODE, LEGACY_TS_CODE}:
            expanded.extend([LEGACY_TS_CODE, CANONICAL_TS_CODE])
        else:
            expanded.append(value)
    return list(dict.fromkeys(expanded))


def resolve_stk_limit_codes(raw: pd.DataFrame) -> pd.DataFrame:
    """Canonicalize the one approved historical code transition.

    Raw rows are never changed on disk. Any out-of-window source or duplicate
    canonical stock-date is rejected instead of being silently selected.
    """
    required = {"trade_date", "ts_code"}
    missing = required - set(raw.columns)
    if missing:
        raise ValueError(f"stk_limit resolution missing columns: {', '.join(sorted(missing))}")

    result = raw.copy()
    if result.empty:
        result["source_ts_code"] = pd.Series(dtype="object")
        result["code_resolution_quality"] = pd.Series(dtype="object")
        return result

    result["trade_date"] = pd.to_datetime(result["trade_date"]).dt.strftime("%Y%m%d")
    result["source_ts_code"] = result["ts_code"].astype(str)
    legacy = result["source_ts_code"].eq(LEGACY_TS_CODE)
    canonical = result["source_ts_code"].eq(CANONICAL_TS_CODE)
    invalid_legacy = legacy & result["trade_date"].gt(LEGACY_LAST_DATE)
    invalid_canonical = canonical & result["trade_date"].lt(CANONICAL_FIRST_DATE)
    if invalid_legacy.any() or invalid_canonical.any():
        rows = result.loc[
            invalid_legacy | invalid_canonical, ["trade_date", "source_ts_code"]
        ].to_dict("records")
        raise ValueError(f"stk_limit source code outside approved effective window: {rows[:5]}")

    result.loc[legacy, "ts_code"] = CANONICAL_TS_CODE
    result["code_resolution_quality"] = "canonical_code"
    result.loc[legacy, "code_resolution_quality"] = "historical_code_alias"

    duplicates = result.duplicated(["trade_date", "ts_code"], keep=False)
    if duplicates.any():
        keys = result.loc[duplicates, ["trade_date", "ts_code", "source_ts_code"]]
        raise ValueError(
            "stk_limit canonical-code conflict: "
            f"{keys.head(10).to_dict('records')}"
        )
    return result.sort_values(["trade_date", "ts_code", "source_ts_code"]).reset_index(drop=True)
