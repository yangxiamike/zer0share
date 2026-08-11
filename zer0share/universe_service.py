"""Versioned, point-in-time A-share universe evaluation."""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from zer0share.api import LocalPro
from zer0share.query.stock import UNIVERSE_ALIASES


LEGACY_PRESETS = {
    "legacy_research_base_v1": "univ_research_base",
    "legacy_trade_base_v1": "univ_trade_base",
}


@dataclass(frozen=True)
class UniverseSpec:
    universe_id: str
    rule_version: str
    data_version: str
    exchanges: tuple[str, ...] = ("SSE", "SZSE")
    boards: tuple[str, ...] = ()
    min_listed_days: int = 183
    exclude_st: bool = True
    exclude_suspended: bool = True
    exclude_one_price_limit: bool = True
    amount_window: int = 20
    min_avg_amount: float | None = 10000.0
    market_cap_field: str | None = "total_mv"
    exclude_bottom_market_cap_quantile: float = 0.0
    index_universe: str | None = None
    unknown_policy: str = "exclude"

    def __post_init__(self) -> None:
        if not self.universe_id or not self.rule_version or not self.data_version:
            raise ValueError("universe_id, rule_version and data_version are required")
        if self.unknown_policy != "exclude":
            raise ValueError("unknown_policy must be 'exclude'")
        if self.min_listed_days < 0 or self.amount_window < 1:
            raise ValueError("listing days and amount window must be positive")
        if self.market_cap_field not in (None, "total_mv", "circ_mv"):
            raise ValueError("market_cap_field must be total_mv, circ_mv or None")
        if not 0 <= self.exclude_bottom_market_cap_quantile < 1:
            raise ValueError("market-cap quantile must be in [0, 1)")

    @property
    def definition_hash(self) -> str:
        payload = dataclasses.asdict(self)
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class UniverseResult:
    membership: pd.DataFrame
    decisions: pd.DataFrame
    metadata: dict[str, Any]


def _parse_as_of(value: str | dt.date) -> tuple[str, dt.date]:
    if isinstance(value, dt.date):
        return value.strftime("%Y%m%d"), value
    try:
        parsed = dt.datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise ValueError("as_of must use YYYYMMDD") from exc
    return value, parsed


def _membership_hash(as_of: str, universe_id: str, codes: list[str]) -> str:
    payload = {"as_of": as_of, "universe_id": universe_id, "ts_codes": sorted(codes)}
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _board(ts_code: str) -> str:
    symbol, _, suffix = str(ts_code).partition(".")
    if suffix == "SH" and symbol.startswith("688"):
        return "STAR"
    if suffix == "SZ" and symbol.startswith(("300", "301")):
        return "CHINEXT"
    if suffix == "BJ":
        return "BEIJING"
    if suffix in {"SH", "SZ"}:
        return "MAINBOARD"
    return "UNKNOWN"


class UniverseService:
    def __init__(self, pro: LocalPro, *, code_version: str = "universe-service-v1"):
        self.pro = pro
        self.code_version = code_version

    def as_of(self, spec: UniverseSpec | str, as_of: str | dt.date) -> UniverseResult:
        day, parsed_day = _parse_as_of(as_of)
        if isinstance(spec, str):
            return self._published_preset(spec, day)
        if self.pro.data_version is not None and spec.data_version != self.pro.data_version:
            raise ValueError(
                f"data_version mismatch: requested {spec.data_version}, "
                f"published {self.pro.data_version}"
            )
        self._require_open_day(day)
        return self._evaluate(spec, day, parsed_day)

    def _require_open_day(self, day: str) -> None:
        calendar = self.pro.trade_cal(
            exchange="SSE", start_date=day, end_date=day, is_open="1", fields="cal_date"
        )
        if calendar.empty:
            raise ValueError(f"as_of is not a published SSE trading day: {day}")

    def _published_preset(self, preset: str, day: str) -> UniverseResult:
        if preset not in LEGACY_PRESETS:
            raise ValueError(f"unknown legacy universe preset: {preset}")
        self._require_universe_partition(preset, day)
        membership = self.pro.universe(universe=preset, trade_date=day)
        codes = sorted(membership["ts_code"].astype(str).tolist()) if not membership.empty else []
        membership_hash = _membership_hash(day, preset, codes)
        output = pd.DataFrame(
            {
                "trade_date": [day] * len(codes),
                "universe": [preset] * len(codes),
                "ts_code": codes,
                "rule_version": ["legacy-v1"] * len(codes),
                "data_version": [self.pro.data_version or "legacy-local-unversioned"] * len(codes),
                "definition_hash": [
                    hashlib.sha256(f"{preset}:legacy-v1".encode("utf-8")).hexdigest()
                ] * len(codes),
                "membership_hash": [membership_hash] * len(codes),
            }
        )
        decisions = pd.DataFrame(
            {
                "trade_date": [day] * len(codes),
                "ts_code": codes,
                "included": [True] * len(codes),
                "reasons": ["published_legacy_membership"] * len(codes),
            }
        )
        return UniverseResult(
            output,
            decisions,
            {
                "universe_id": preset,
                "as_of": day,
                "rule_version": "legacy-v1",
                "data_version": self.pro.data_version or "legacy-local-unversioned",
                "membership_hash": membership_hash,
                "source_dates": {"membership": day},
                "code_version": self.code_version,
                "legacy": True,
            },
        )

    def _require_universe_partition(self, universe_id: str, day: str) -> None:
        internal = UNIVERSE_ALIASES.get(universe_id, universe_id)
        if self.pro.universe_dir is not None:
            path = self.pro.universe_dir / universe_id / f"date={day}" / "data.parquet"
        else:
            path = (
                self.pro.data_dir
                / "stock"
                / "universe"
                / f"name={internal}"
                / f"date={day}"
                / "data.parquet"
            )
        if not path.is_file():
            raise FileNotFoundError(f"published universe partition not found: {path}")

    def _partition_known(self, table: str, day: str) -> bool:
        return (
            self.pro.data_dir / "stock" / table / f"date={day}" / "data.parquet"
        ).is_file()

    def _evaluate(self, spec: UniverseSpec, day: str, parsed_day: dt.date) -> UniverseResult:
        basic = self.pro.stock_basic(
            list_status=None,
            fields="ts_code,exchange,list_date,delist_date",
        ).copy()
        as_of_ts = pd.Timestamp(parsed_day)
        basic["list_date_parsed"] = pd.to_datetime(basic["list_date"], errors="coerce")
        basic["delist_date_parsed"] = pd.to_datetime(basic["delist_date"], errors="coerce")
        candidates = basic.loc[
            basic["list_date_parsed"].notna()
            & (basic["list_date_parsed"] <= as_of_ts)
            & (basic["delist_date_parsed"].isna() | (basic["delist_date_parsed"] > as_of_ts))
        ].copy()
        candidates["board"] = candidates["ts_code"].map(_board)
        candidates["listed_days"] = candidates["list_date_parsed"].map(
            lambda value: (as_of_ts - value).days
        )

        daily = self.pro.daily(
            trade_date=day, fields="ts_code,trade_date,high,low,close,amount"
        ).drop(columns=["trade_date"])
        candidates = candidates.merge(daily, on="ts_code", how="left")

        status = self.pro.stock_status_daily(
            trade_date=day, fields="ts_code,is_st,st_source,st_quality"
        )
        candidates = candidates.merge(status, on="ts_code", how="left")

        suspension_known = self._partition_known("suspend_d", day)
        suspended_codes: set[str] = set()
        if suspension_known:
            suspended_codes = set(
                self.pro.suspend_d(trade_date=day, fields="ts_code")["ts_code"].astype(str)
            )

        limit_known = self._partition_known("stk_limit", day)
        if limit_known:
            limits = self.pro.stk_limit(
                trade_date=day, fields="ts_code,up_limit,down_limit"
            )
            candidates = candidates.merge(limits, on="ts_code", how="left")
        else:
            candidates["up_limit"] = pd.NA
            candidates["down_limit"] = pd.NA

        daily_basic_known = self._partition_known("daily_basic", day)
        if daily_basic_known and spec.market_cap_field is not None:
            market_caps = self.pro.daily_basic(
                trade_date=day, fields=f"ts_code,{spec.market_cap_field}"
            )
            candidates = candidates.merge(market_caps, on="ts_code", how="left")
        elif spec.market_cap_field is not None:
            candidates[spec.market_cap_field] = pd.NA

        amount_stats = self._rolling_amount(day, spec.amount_window)
        candidates = candidates.merge(amount_stats, on="ts_code", how="left")

        index_codes: set[str] | None = None
        if spec.index_universe is not None:
            self._require_universe_partition(spec.index_universe, day)
            index_codes = set(
                self.pro.universe(universe=spec.index_universe, trade_date=day)["ts_code"].astype(str)
            )

        cutoff = None
        if spec.market_cap_field and spec.exclude_bottom_market_cap_quantile:
            known_caps = pd.to_numeric(candidates[spec.market_cap_field], errors="coerce").dropna()
            if not known_caps.empty:
                cutoff = float(known_caps.quantile(spec.exclude_bottom_market_cap_quantile))

        decision_rows = []
        for row in candidates.itertuples(index=False):
            reasons: list[str] = []
            if spec.exchanges and row.exchange not in spec.exchanges:
                reasons.append("exchange_excluded")
            if spec.boards and row.board not in spec.boards:
                reasons.append("board_excluded")
            if row.listed_days < spec.min_listed_days:
                reasons.append("insufficient_listing_age")
            if pd.isna(row.close):
                reasons.append("unknown_daily_bar")
            if spec.exclude_st:
                if pd.isna(row.is_st):
                    reasons.append("unknown_st")
                elif bool(row.is_st):
                    reasons.append("st")
            if spec.exclude_suspended:
                if not suspension_known:
                    reasons.append("unknown_suspension")
                elif row.ts_code in suspended_codes:
                    reasons.append("suspended")
            if spec.min_avg_amount is not None:
                if pd.isna(row.avg_amount) or row.amount_observations < spec.amount_window:
                    reasons.append("unknown_amount_window")
                elif row.avg_amount < spec.min_avg_amount:
                    reasons.append("insufficient_liquidity")
            if spec.market_cap_field is not None:
                cap = getattr(row, spec.market_cap_field)
                if not daily_basic_known or pd.isna(cap):
                    reasons.append("unknown_market_cap")
                elif cutoff is not None and float(cap) < cutoff:
                    reasons.append("market_cap_excluded")
            if spec.exclude_one_price_limit:
                if not limit_known or pd.isna(row.up_limit) or pd.isna(row.down_limit):
                    reasons.append("unknown_price_limit")
                elif not pd.isna(row.high) and not pd.isna(row.low):
                    if row.high == row.low and row.high in (row.up_limit, row.down_limit):
                        reasons.append("one_price_limit")
            if index_codes is not None and row.ts_code not in index_codes:
                reasons.append("outside_index_universe")
            decision_rows.append(
                {
                    "trade_date": day,
                    "ts_code": row.ts_code,
                    "included": not reasons,
                    "reasons": ";".join(reasons) if reasons else "included",
                }
            )

        decisions = pd.DataFrame(
            decision_rows,
            columns=["trade_date", "ts_code", "included", "reasons"],
        ).sort_values("ts_code").reset_index(drop=True)
        codes = decisions.loc[decisions["included"], "ts_code"].astype(str).tolist()
        membership_hash = _membership_hash(day, spec.universe_id, codes)
        membership = pd.DataFrame(
            {
                "trade_date": [day] * len(codes),
                "universe": [spec.universe_id] * len(codes),
                "ts_code": codes,
                "rule_version": [spec.rule_version] * len(codes),
                "data_version": [spec.data_version] * len(codes),
                "definition_hash": [spec.definition_hash] * len(codes),
                "membership_hash": [membership_hash] * len(codes),
            }
        )
        metadata = {
            "universe_id": spec.universe_id,
            "as_of": day,
            "rule_version": spec.rule_version,
            "data_version": spec.data_version,
            "definition_hash": spec.definition_hash,
            "membership_hash": membership_hash,
            "code_version": self.code_version,
            "source_dates": {
                "stock_basic_snapshot": self.pro.data_version or "local-current-snapshot",
                "daily": day,
                "stock_status": day,
                "suspension": day if suspension_known else None,
                "daily_basic": day if daily_basic_known else None,
                "price_limit": day if limit_known else None,
                "amount_window_end": day,
            },
            "included": len(codes),
            "considered": len(decisions),
            "unknown_policy": spec.unknown_policy,
        }
        return UniverseResult(membership, decisions, metadata)

    def _rolling_amount(self, day: str, window: int) -> pd.DataFrame:
        calendar = self.pro.trade_cal(
            exchange="SSE", end_date=day, is_open="1", fields="cal_date"
        )
        dates = calendar["cal_date"].astype(str).tail(window).tolist()
        if not dates:
            return pd.DataFrame(columns=["ts_code", "avg_amount", "amount_observations"])
        daily = self.pro.daily(
            start_date=dates[0], end_date=dates[-1], fields="ts_code,trade_date,amount"
        )
        daily = daily.loc[daily["trade_date"].isin(dates)]
        return (
            daily.groupby("ts_code", as_index=False)
            .agg(avg_amount=("amount", "mean"), amount_observations=("amount", "count"))
        )
