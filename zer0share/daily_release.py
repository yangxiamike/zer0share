"""Checkpointed daily release orchestration, disabled for formal use by default."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo


SHANGHAI = ZoneInfo("Asia/Shanghai")


@dataclass(frozen=True)
class DailyRunAuthorization:
    historical_migration_accepted: bool = False
    downstream_dual_run_accepted: bool = False
    formal_switch_authorized: bool = False

    @property
    def execute_allowed(self) -> bool:
        return (
            self.historical_migration_accepted
            and self.downstream_dual_run_accepted
            and self.formal_switch_authorized
        )


@dataclass(frozen=True)
class DailyAdapters:
    is_trade_day: Callable[[str], bool]
    discover_gaps: Callable[[str], list[dict[str, Any]]]
    sync_missing: Callable[[str, list[dict[str, Any]], str], dict[str, Any]] | None = None
    ingest_raw: Callable[[str, str], dict[str, Any]] | None = None
    validate_release: Callable[[str, str], dict[str, Any]] | None = None
    publish_release: Callable[[str, str], dict[str, Any]] | None = None
    refresh_universes: Callable[[str, str], dict[str, Any]] | None = None
    verify_api: Callable[[str, str], dict[str, Any]] | None = None
    notify: Callable[[dict[str, Any]], None] | None = None


class DailyReleaseOrchestrator:
    """Run or preview one idempotent daily chain.

    No scheduler is registered here. Mutating execution is unavailable until all
    three acceptance flags are supplied by the release owner.
    """

    def __init__(
        self,
        state_root: str | Path,
        adapters: DailyAdapters,
        authorization: DailyRunAuthorization | None = None,
    ):
        self.state_root = Path(state_root).resolve()
        self.adapters = adapters
        self.authorization = authorization or DailyRunAuthorization()

    def run(self, trade_date: str, *, execute: bool = False) -> dict[str, Any]:
        self._validate_date(trade_date)
        run_id = f"a-share-daily-{trade_date}"
        if execute and not self.authorization.execute_allowed:
            raise PermissionError(
                "formal daily execution requires historical migration, downstream "
                "dual-run acceptance and explicit schedule-switch authorization"
            )
        if not execute:
            return self._dry_run(trade_date, run_id)
        self.state_root.mkdir(parents=True, exist_ok=True)
        run_dir = self.state_root / run_id
        run_dir.mkdir(exist_ok=True)
        completed = self._read_completed(run_dir)
        if "complete" in completed:
            return completed["complete"]

        context = {
            "run_id": run_id,
            "trade_date": trade_date,
            "mode": "execute",
            "overwrite": False,
        }
        try:
            is_trade_day = self._step(
                run_dir,
                10,
                "trade_day_check",
                lambda: {"is_trade_day": bool(self.adapters.is_trade_day(trade_date))},
            )
            if not is_trade_day["is_trade_day"]:
                result = {**context, "status": "skipped_non_trading_day", "steps": self._events(run_dir)}
                self._write_event(run_dir, 99, "complete", result)
                return result

            gaps = self._step(
                run_dir,
                20,
                "gap_discovery",
                lambda: {"gaps": self.adapters.discover_gaps(trade_date)},
            )["gaps"]
            self._required("sync_missing")
            self._step(
                run_dir,
                30,
                "sync_missing",
                lambda: self.adapters.sync_missing(trade_date, gaps, run_id),
            )
            self._required("ingest_raw")
            self._step(
                run_dir,
                40,
                "raw_ingest",
                lambda: self.adapters.ingest_raw(trade_date, run_id),
            )
            self._required("validate_release")
            validation = self._step(
                run_dir,
                50,
                "quality_gate",
                lambda: self.adapters.validate_release(trade_date, run_id),
            )
            if validation.get("decision") != "accepted":
                raise RuntimeError("quality gate rejected the daily release")
            self._required("publish_release")
            publication = self._step(
                run_dir,
                60,
                "atomic_publish",
                lambda: self.adapters.publish_release(trade_date, run_id),
            )
            self._required("refresh_universes")
            self._step(
                run_dir,
                70,
                "universe_refresh",
                lambda: self.adapters.refresh_universes(trade_date, run_id),
            )
            self._required("verify_api")
            visibility = self._step(
                run_dir,
                80,
                "api_visibility",
                lambda: self.adapters.verify_api(trade_date, run_id),
            )
            result = {
                **context,
                "status": "completed",
                "publication": publication,
                "visibility": visibility,
                "steps": self._events(run_dir),
            }
            self._write_event(run_dir, 99, "complete", result)
            if self.adapters.notify is not None:
                self.adapters.notify(result)
            return result
        except Exception as exc:
            failure = {
                **context,
                "status": "failed",
                "error_type": type(exc).__name__,
                "error": str(exc),
                "steps": self._events(run_dir),
            }
            self._write_event(run_dir, 98, "failure", failure, allow_existing=True)
            if self.adapters.notify is not None:
                self.adapters.notify(failure)
            raise

    def _dry_run(self, trade_date: str, run_id: str) -> dict[str, Any]:
        is_trade_day = bool(self.adapters.is_trade_day(trade_date))
        gaps = self.adapters.discover_gaps(trade_date) if is_trade_day else []
        return {
            "run_id": run_id,
            "trade_date": trade_date,
            "mode": "dry_run",
            "status": "ready" if is_trade_day else "skipped_non_trading_day",
            "is_trade_day": is_trade_day,
            "gaps": gaps,
            "would_mutate": False,
            "planned_steps": [
                "sync_missing",
                "raw_ingest",
                "quality_gate",
                "atomic_publish",
                "universe_refresh",
                "api_visibility",
                "notify",
            ] if is_trade_day else [],
            "formal_execution_allowed": self.authorization.execute_allowed,
        }

    def _required(self, name: str) -> None:
        if getattr(self.adapters, name) is None:
            raise RuntimeError(f"daily adapter is required for execution: {name}")

    def _step(self, run_dir: Path, number: int, name: str, action):
        completed_path = run_dir / f"{number:02d}-{name}-completed.json"
        if completed_path.is_file():
            return json.loads(completed_path.read_text(encoding="utf-8"))["result"]
        self._write_event(
            run_dir,
            number,
            f"{name}-started",
            {"run_id": run_dir.name, "step": name, "status": "started"},
            allow_existing=True,
        )
        result = action()
        if not isinstance(result, dict):
            raise TypeError(f"daily step {name} must return a dict")
        self._write_event(
            run_dir,
            number,
            f"{name}-completed",
            {"run_id": run_dir.name, "step": name, "status": "completed", "result": result},
        )
        return result

    def _write_event(
        self,
        run_dir: Path,
        number: int,
        name: str,
        payload: dict[str, Any],
        *,
        allow_existing: bool = False,
    ) -> None:
        path = run_dir / f"{number:02d}-{name}.json"
        try:
            with path.open("x", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2)
                handle.write("\n")
        except FileExistsError:
            if not allow_existing:
                raise

    def _read_completed(self, run_dir: Path) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        complete = run_dir / "99-complete.json"
        if complete.is_file():
            result["complete"] = json.loads(complete.read_text(encoding="utf-8"))
        return result

    @staticmethod
    def _events(run_dir: Path) -> list[str]:
        return sorted(path.name for path in run_dir.glob("*.json"))

    @staticmethod
    def _validate_date(value: str) -> None:
        try:
            datetime.strptime(value, "%Y%m%d")
        except ValueError as exc:
            raise ValueError("trade_date must use YYYYMMDD") from exc
