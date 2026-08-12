"""Phase 1: 用 baostock 重建 25 个 tushare stock_st 空洞日的 ST 集合（只读）。

不写 data/、不写 db/、不改 Parquet。baostock 逐证券单次查询 isST，
daily_kline / suspend_d / stock_basic / 邻日 stock_st 构造点时 active universe，
逐日守恒校验 + ST 集合 SHA-256，输出报告到 docs/superpowers/reports/。

用法:
    python scripts/reconstruct_stock_st_holes.py            # 完整跑
    python scripts/reconstruct_stock_st_holes.py --limit 50 # 只跑前 50 只证券
    python scripts/reconstruct_stock_st_holes.py --report <path>  # 指定报告输出
"""
import argparse
import hashlib
import json
import sys
import tempfile
import time
from datetime import date, datetime
from pathlib import Path

import baostock as bs
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = REPO_ROOT / "data"
REPORT_DIR = REPO_ROOT / "docs" / "superpowers" / "reports"
CACHE_FILE = (
    Path(tempfile.gettempdir()) / "zer0share_stock_st_phase1" / "cache.jsonl"
)

HOLE_DAYS = [
    "20160810", "20160819", "20160922", "20161010", "20161205",
    "20170117", "20170623",
    "20190401", "20191024", "20191104", "20191128",
    "20200102", "20200220", "20200225", "20200316", "20200423", "20200618",
    "20200708", "20200720", "20200803", "20200804", "20200824", "20201120",
    "20210129", "20210316",
]
MIN_DATE, MAX_DATE = HOLE_DAYS[0], HOLE_DAYS[-1]
BS_FIELDS = "date,code,isST,tradestatus"
MAX_ATTEMPTS = 3
BACKOFF = (1.0, 3.0, 7.0)


def _ts_to_bs(code: str) -> str:
    root, exchange = code.rsplit(".", 1)
    return f"{exchange.lower()}.{root}"


def _read_codes(path: Path, col: str = "ts_code") -> set[str]:
    return set(pd.read_parquet(path, columns=[col])[col])


def load_stock_basic() -> tuple[pd.DataFrame, dict[str, str], dict[str, str | None]]:
    df = pd.read_parquet(DATA_DIR / "stock" / "basic" / "data.parquet")
    is_a = df["ts_code"].str.endswith((".SH", ".SZ"))
    is_b = df["symbol"].str.startswith(("200", "900"))
    df = df[is_a & ~is_b].copy()
    list_map = dict(zip(df["ts_code"], df["list_date"].fillna("")))
    delist_map = dict(zip(df["ts_code"], df["delist_date"].fillna("")))
    return df, list_map, delist_map


def build_active_universes(
    list_map: dict[str, str], delist_map: dict[str, str | None]
) -> dict[str, set[str]]:
    """basic_active(D) = 上市区间覆盖 D 的非 BJ A 股。"""
    out: dict[str, set[str]] = {}
    for day in HOLE_DAYS:
        active = {
            code
            for code, ld in list_map.items()
            if ld and ld <= day and (not delist_map[code] or delist_map[code] > day)
        }
        out[day] = active
    return out


def build_oracle_sets() -> tuple[dict[str, set[str]], dict[str, set[str]], dict[str, list[str]]]:
    daily: dict[str, set[str]] = {}
    suspend: dict[str, set[str]] = {}
    excluded_bj: dict[str, list[str]] = {}
    for day in HOLE_DAYS:
        d = _read_codes(DATA_DIR / "stock" / "daily_kline" / f"date={day}" / "data.parquet")
        s = _read_codes(DATA_DIR / "stock" / "suspend_d" / f"date={day}" / "data.parquet")
        excluded_bj[day] = sorted((d | s) & {c for c in d | s if c.endswith(".BJ")})
        daily[day] = {c for c in d if not c.endswith(".BJ")}
        suspend[day] = {c for c in s if not c.endswith(".BJ")}
    return daily, suspend, excluded_bj


def build_st_candidates() -> dict[str, set[str]]:
    """每个空洞日的邻日（前/后最近非空）tushare stock_st 并集。"""
    st_dir = DATA_DIR / "stock" / "stock_st"
    nonempty = sorted(
        p.parent.name.removeprefix("date=")
        for p in st_dir.glob("date=*/data.parquet")
        if not pd.read_parquet(p, columns=["ts_code"]).empty
    )
    out: dict[str, set[str]] = {}
    for day in HOLE_DAYS:
        prev = max((d for d in nonempty if d < day), default=None)
        nxt = min((d for d in nonempty if d > day), default=None)
        codes: set[str] = set()
        for adj in (prev, nxt):
            if adj is None:
                continue
            codes |= _read_codes(st_dir / f"date={adj}" / "data.parquet")
        out[day] = {c for c in codes if not c.endswith(".BJ")}
    return out


def load_cache() -> dict[str, dict]:
    if not CACHE_FILE.exists():
        return {}
    out = {}
    for line in CACHE_FILE.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        out[entry["ts_code"]] = entry
    return out


def append_cache(entry: dict) -> None:
    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    with CACHE_FILE.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def fetch_security(bs_code: str, start: str, end: str) -> list[list[str]]:
    last_err = ""
    for attempt in range(MAX_ATTEMPTS):
        rs = bs.query_history_k_data_plus(
            bs_code, BS_FIELDS,
            start_date=start, end_date=end,
            frequency="d", adjustflag="3",
        )
        if rs.error_code == "0":
            df = rs.get_data()
            return df[["date", "isST", "tradestatus"]].values.tolist()
        last_err = f"{rs.error_code}:{rs.error_msg}"
        if attempt < MAX_ATTEMPTS - 1:
            time.sleep(BACKOFF[attempt])
    raise RuntimeError(last_err)


def query_window(list_date: str, delist_date: str | None) -> tuple[str, str] | None:
    start = max(MIN_DATE, list_date)
    end = min(MAX_DATE, delist_date if delist_date else MAX_DATE)
    if start > end:
        return None
    return (
        f"{start[:4]}-{start[4:6]}-{start[6:]}",
        f"{end[:4]}-{end[4:6]}-{end[6:]}",
    )


def fetch_all(
    query_plan: dict[str, tuple[str, str]], cache: dict[str, dict], limit: int | None
) -> dict[str, dict]:
    todos = [
        (code, w)
        for code, w in query_plan.items()
        if cache.get(code, {}).get("status") != "ok"
    ]
    if limit is not None:
        todos = todos[:limit]
    done = 0
    total = len(todos)
    for i, (code, (s, e)) in enumerate(todos, start=1):
        try:
            rows = fetch_security(_ts_to_bs(code), s, e)
            entry = {"ts_code": code, "status": "ok", "rows": rows}
        except RuntimeError as exc:
            entry = {"ts_code": code, "status": "error", "error": str(exc)}
        append_cache(entry)
        cache[code] = entry
        done += 1
        if done % 100 == 0 or done == total:
            el = time.perf_counter()
            print(
                f"[fetch] {done}/{total} {code} {entry['status']}",
                flush=True,
            )
    return cache


def classify_day(
    day: str,
    universe: set[str],
    results: dict[str, dict],
) -> dict:
    st: list[str] = []
    not_st: list[str] = []
    unknown_api: list[str] = []
    unknown_missing: list[str] = []
    unknown_bad: list[str] = []
    unknown_dupe: list[str] = []
    duplicate_consistent: list[str] = []
    suspended: list[str] = []

    for code in universe:
        entry = results.get(code)
        if entry is None or entry.get("status") != "ok":
            unknown_api.append(code)
            continue
        day_rows = [r for r in entry["rows"] if r[0].replace("-", "") == day]
        if not day_rows:
            unknown_missing.append(code)
            continue
        values = {r[1] for r in day_rows}
        if len(values) > 1:
            unknown_dupe.append(code)
            continue
        if len(day_rows) > 1:
            duplicate_consistent.append(code)
        is_st = day_rows[0][1]
        if is_st == "1":
            st.append(code)
        elif is_st == "0":
            not_st.append(code)
        else:
            unknown_bad.append(code)
        if day_rows[0][2] == "0":
            suspended.append(code)

    st_sorted = sorted(st)
    sha = hashlib.sha256("\n".join(st_sorted).encode("utf-8")).hexdigest()
    unknown = (
        unknown_api + unknown_missing + unknown_bad + unknown_dupe
    )
    complete = (
        not unknown
        and not duplicate_consistent
        and len(st_sorted) + len(not_st) == len(universe)
    )
    return {
        "active_universe_count": len(universe),
        "active_universe": sorted(universe),
        "isST1_count": len(st_sorted),
        "isST0_count": len(not_st),
        "unknown_count": len(unknown),
        "unknown_api": unknown_api,
        "unknown_missing": unknown_missing,
        "unknown_bad": unknown_bad,
        "unknown_dupe": unknown_dupe,
        "duplicate_consistent_count": len(duplicate_consistent),
        "suspended_count": len(suspended),
        "suspended": suspended,
        "full_market_complete": complete,
        "st_set": st_sorted,
        "st_set_sha256": sha,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--report", type=Path, default=REPORT_DIR / "2026-08-10-stock-st-phase1-holes-reconstruction.json")
    args = parser.parse_args()

    print(f"Phase 1: 重建 {len(HOLE_DAYS)} 个空洞日 {MIN_DATE}~{MAX_DATE}", flush=True)
    basic_df, list_map, delist_map = load_stock_basic()
    basic_active = build_active_universes(list_map, delist_map)
    daily, suspend, excluded_bj = build_oracle_sets()
    st_candidates = build_st_candidates()

    query_plan: dict[str, tuple[str, str]] = {}
    universes: dict[str, set[str]] = {}
    conflicts: dict[str, list[str]] = {}
    for day in HOLE_DAYS:
        u = basic_active[day] | daily[day] | suspend[day] | st_candidates[day]
        universes[day] = u
        conflicts[day] = sorted((daily[day] | suspend[day] | st_candidates[day]) - basic_active[day])
        for code in u:
            if code in query_plan:
                continue
            w = query_window(list_map.get(code, MIN_DATE), delist_map.get(code))
            if w is not None:
                query_plan[code] = w
    print(f"证券全集 union: {len(query_plan)} 只", flush=True)

    cache = load_cache()
    if not cache:
        print(f"缓存: {CACHE_FILE} (空, 全新跑)", flush=True)
    else:
        ok = sum(1 for e in cache.values() if e.get("status") == "ok")
        print(f"缓存: {CACHE_FILE} ({ok} 已完成, {len(cache)-ok} 待重试)", flush=True)

    bs.login()
    try:
        results = fetch_all(query_plan, cache, args.limit)
    finally:
        bs.logout()

    days_report: dict[str, dict] = {}
    for day in HOLE_DAYS:
        r = classify_day(day, universes[day], results)
        r["universe_conflict"] = conflicts[day]
        r["excluded_bj"] = excluded_bj[day]
        days_report[day] = r

    complete_days = [d for d, r in days_report.items() if r["full_market_complete"]]
    partial_days = [d for d, r in days_report.items() if not r["full_market_complete"]]
    overall_sha = hashlib.sha256(
        "\n".join(f"{d}:{days_report[d]['st_set_sha256']}" for d in HOLE_DAYS).encode()
    ).hexdigest()

    report = {
        "meta": {
            "phase": 1,
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "hole_days": HOLE_DAYS,
            "min_date": MIN_DATE,
            "max_date": MAX_DATE,
            "query_securities": len(query_plan),
            "cache_file": str(CACHE_FILE),
        },
        "days": days_report,
        "summary": {
            "days_total": len(HOLE_DAYS),
            "days_complete": len(complete_days),
            "days_partial": partial_days,
            "overall_sha256": overall_sha,
        },
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== Phase 1 逐日结果 ===")
    for day in HOLE_DAYS:
        r = days_report[day]
        mark = "OK" if r["full_market_complete"] else "!!"
        print(
            f"{day} {mark} active={r['active_universe_count']:5d} "
            f"isST1={r['isST1_count']:4d} isST0={r['isST0_count']:5d} "
            f"unknown={r['unknown_count']:3d} suspend={r['suspended_count']:4d} "
            f"conflict={len(r['universe_conflict']):3d} bj_excl={len(r['excluded_bj']):3d} "
            f"sha={r['st_set_sha256'][:12]}"
        )
    print(f"\n完成: {len(complete_days)}/{len(HOLE_DAYS)} 天 full_market_complete")
    if partial_days:
        print(f"未完整: {partial_days}")
    print(f"报告: {args.report}")
    print(f"整体 SHA-256: {overall_sha}")
    return 0 if not partial_days else 1


if __name__ == "__main__":
    sys.exit(main())
