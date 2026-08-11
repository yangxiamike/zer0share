# stock_status_vendor 验收记录

## 数据与隔离

- 运行范围：`20090105` 至 `20260807`，基础键来自 zer0share `daily_kline`。
- vendor 仅保留 `trade_date, ts_code, is_st`，官方 `stock_st` 未被写入、别名或合并。

## 覆盖裁决与物理完整性

- 覆盖裁决只读取 `data/stock/stock_status_coverage.json`，禁止用“非空官方日”启发式推断。
- 2016-08-09 至 2026-08-07（排除台账列明的 25 个空洞日）为官方已证明覆盖；2016-08-08 以前和 25 个空洞日均为未证明。
- 未证明日期有 vendor 行才 fallback，否则保持 `unknown`；不得解释为 `False`。
- 独立的 `data/stock/stock_status_official_integrity.json` 只验证台账已证明且本次审计涉及的官方物理分区，不承担覆盖证明。
- 本次核对 2402 个官方分区；缺分区、缺证据、schema/行数/SHA-256 漂移均 fail-closed，禁止静默转为 `False` 或 vendor fallback。
- 重叠冲突逐行写入 `conflicts.parquet`，由官方裁决。

## 结果摘要

```json
{
  "dates": 4090,
  "daily_rows": 14329095,
  "official_covered_rows": 10538732,
  "vendor_fallback_rows": 3777199,
  "unknown_rows": 13164,
  "overlap_rows": 10460413,
  "conflict_rows": 77
}
```

特殊对账见 `coverage.json`；申万历史缺口见 `industry_coverage.json`。不引入其他行业源，不做未来分类回填。
