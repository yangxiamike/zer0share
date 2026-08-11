# A 股历史日频接入与研究使用说明

本文只负责 zer0share 的 A 股/Tushare 执行细节。跨资产通用的数据卡、质量 issue、血缘、证据和发布门禁以 `D:\tacolake\docs\historical_data_onboarding.md` 为唯一权威；本文不复制其字段契约。

## 认证范围

- 日期：2009-01-05 至 2026-08-07。
- 默认市场：上海、深圳；北交所不进入默认研究和交易口径。
- 交易日基准：本地 `trade_cal(exchange="SSE", is_open=1)`。
- 正常读取：`zer0share.pro_api()`；原始 Parquet 只读，不原地修复。

## 显式研究解析

- 原始 `stk_limit()` 保持 Tushare 物理代码和原字段不变。
- 研究使用 `stk_limit_research()`：`000043.SZ` 截至 2019-12-13 映射为 `001914.SZ`，2019-12-16 起读取 `001914.SZ`。
- 返回 `source_ts_code` 与 `code_resolution_quality`；同一规范代码/股票日出现多个来源时直接报错，不择优、不双计。
- `stock_status_daily()` 是历史股票池唯一统一 ST 状态入口；`unknown` 不得解释为非 ST。

## 缺口的最小影响规则

- `daily_basic` 缺失：只跳过该股票日的市值排名及依赖因子。
- `stk_limit` 在研究解析后仍缺失：该股票日不可交易；研究池的非交易分析不因此整日失败。
- 申万一级为空：只跳过该股票日的行业中性化、行业排名或行业约束；其他因子仍可用。
- 不前填、不后填、不用未来行业或状态回填，也不扩大为整日跳过。

## 历史股票池补建

先做单日预检，确认核心 SH/SZ `stock_status_daily` 的 unknown 为 0，再运行：

```powershell
uv run python main.py build-universe --historical-backfill
```

该开关固定为 2009-01-05 至 2013-01-03，不能与日期参数或 `--force` 同用；2013-01-04 以后分区不在写入范围。历史模式允许指数首次可靠权重之前写入可审计空分区，禁止借用未来成分。已存在目标只有内容一致才复用，内容不同立即停止。

## 发布验收

1. 运行新增代码解析和历史股票池测试。
2. 运行 `scripts/audit_a_share_research_certification.py`，核对原始 `stk_limit` 前后 manifest 完全一致。
3. 核对六类股票池覆盖全部 4,274 个开市日、逐日唯一键为 0 重复。
4. 核对解析后 SH/SZ 涨跌停只剩已登记的 3 个股票日缺口。
5. 运行 zer0share 全量测试与 LocalPro/API 冒烟。
6. 同步 tacolake 的数据卡、issue、血缘、证据索引和验证结果；不复制物理数据。
