# BaoStock / `stock_st` 历史实验归档

- 归档日期：2026-08-12
- 原实验日期：2026-08-10
- 状态：**inactive / failed validation**
- 验证结论：25 个目标空洞日中，**0/25** 通过全市场完整性门禁；不得据此生成或发布生产 `stock_st` 数据。

## 边界

本目录只保存暂停实验的文字与脚本快照，用于追溯当时的设计、验证和重建思路。归档内容不属于 `zer0share` 生产包，不得导入、调用、注册为入口、接入 CI 或加入任何调度任务，也不得用于写入或覆盖生产数据。

暂停原因是 BaoStock 全市场验证未完成且存在大量接口失败，无法证明目标日期没有未知证券。恢复研究需要用户重新授权，并从只读验证、数据源口径和完整性门禁重新开始。

当时提议的依赖版本为 `baostock>=0.9.3`，这里只作文字快照；正式 `pyproject.toml` 未加入该依赖。

## 来源快照

| 归档文件 | 原来源路径 | 原文件 SHA-256 |
|---|---|---|
| `reconstruct_stock_st_holes.py` | `scripts/reconstruct_stock_st_holes.py` | `152bce15e396bd3051a22fd61cf71e105385ea0610a45e185ffd4e19930158b5` |
| `verify_stock_st_holes.py` | `scripts/verify_stock_st_holes.py` | `a52061f11ef9bb231bce2ef48b90cad9bc5dda52b9b7cf8f508bc69f539b20b6` |
| `2026-08-10-baostock-stock-st-backfill-plan.md` | `docs/superpowers/specs/2026-08-10-baostock-stock-st-backfill-plan.md` | `255b86b8f2504a15d8d4c1de170855d747fa96da0c875ecd1c1d3a1e69b79d37` |
| `2026-08-10-baostock-stock-st-full-market-validation-review.md` | `docs/superpowers/specs/2026-08-10-baostock-stock-st-full-market-validation-review.md` | `b923061d75344500aaed539cbacf6b2ca12891b2fd689b24d42e723282f8324f` |
| `2026-08-10-stock-st-full-history-reconstruction-plan.md` | `docs/superpowers/specs/2026-08-10-stock-st-full-history-reconstruction-plan.md` | `d8d99d551b20ee5748e1ba99b8858de6837ade836d82cf9557f7c3c47189fc71` |

大型 JSON 报告、缓存、日志、数据库、Parquet、运行数据及 `scripts/899_polluted_days.json` 均未归档到 Git。
