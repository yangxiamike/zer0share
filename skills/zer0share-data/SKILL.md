---
name: zer0share-data
description: Use when the user wants Chinese A-share, index, industry, futures, options, or stock-universe data from a local zer0share checkout instead of live Tushare, and the answer should come from synced Parquet/DuckDB data queried through `zer0share.pro_api()`.
---

# zer0share-data

用这个 skill 把中文金融数据需求转成 zer0share 的本地查询流程。

默认只查本地 Parquet/DuckDB 快照，不访问在线 Tushare，也不消耗 Tushare 积分。

## Core Rules

- 默认入口是 `from zer0share import pro_api`。
- 动态分发入口 `pro.query(api_name, **kwargs)` 仍然可用。
- 本地查询不需要在线 `TUSHARE_TOKEN`，但 `pro_api()` 仍然需要能读到 `config/settings.toml`。
- 所有日期参数使用 `YYYYMMDD`。
- 不要把 `trade_date` 和 `start_date` / `end_date` 混用。
- 先做小查询，再扩大字段和时间范围。
- 只能回答当前仓库里已经实现的本地接口；不要虚构财报、宏观、新闻、实时行情、基金、港股或美股能力。
- 如果缺表，给出当前仓库里真实存在的同步或构建命令；不要编造不存在的 CLI 用法。

## Environment Check

先确认配置文件存在。

如果 `config/settings.toml` 不存在，直接说明缺少本地配置，并给出创建方式：

- PowerShell: `Copy-Item -LiteralPath config/settings.example.toml -Destination config/settings.toml -Force`
- POSIX shell: `cp config/settings.example.toml config/settings.toml`

然后再做导入检查：

```bash
uv run python -c "from zer0share import pro_api; print(type(pro_api('config/settings.toml')).__name__)"
```

结果判断：

- 导入失败或配置报错：直接报告真实错误。
- `FileNotFoundError` 指向某张表：说明本地数据还没同步好，并给出真实命令。
- `ValueError` 指向日期或字段：说明查询参数不合法。

## Basic Query Pattern

```python
from zer0share import pro_api

pro = pro_api("config/settings.toml")

df = pro.daily(
    ts_code="000001.SZ",
    start_date="20240101",
    end_date="20240131",
)
```

动态接口名仍可这样调用：

```python
df = pro.query(
    "daily",
    ts_code="000001.SZ",
    start_date="20240101",
    end_date="20240131",
)
```

命令行脚本可以直接跑本地查询：

```bash
uv run python skills/zer0share-data/scripts/query_local.py daily --params "{\"ts_code\":\"000001.SZ\",\"start_date\":\"20240101\",\"end_date\":\"20240131\"}" --head 10
```

Windows / PowerShell 更稳的方式是把参数放进 JSON 文件，再用 `--params-file`：

```bash
uv run python skills/zer0share-data/scripts/query_local.py daily --params-file C:/tmp/daily.json --head 10
```

## Intent Handling

把用户意图映射到这些本地接口：

- 股票基础资料: `stock_basic`
- 交易日历: `trade_cal`
- 股票日线 / 复权行情: `daily`, `pro_bar`, `adj_factor`
- 每日估值和指标: `daily_basic`
- ST / 停牌 / 涨跌停: `stock_st`, `suspend_d`, `stk_limit`
- 指数日线和成分权重: `index_daily`, `index_weight`
- 申万行业分类: `index_classify`
- 申万行业成分: `index_member_all`
- 中信行业成分: `ci_index_member`
- 股票池: `universe`
- 期货: `fut_basic`, `fut_daily`, `fut_holding`, `fut_wsr`, `fut_settle`, `fut_mapping`, `ft_limit`, `fut_weekly`, `fut_monthly`, `fut_index_daily`, `fut_weekly_detail`
- 期权: `opt_basic`, `opt_daily`

`pro.query()` 还支持这些别名：

- `sw_classify` -> `index_classify`
- `sw_member` -> `index_member_all`
- `ci_member` -> `ci_index_member`

精确参数和当前支持范围看 `references/api.md`。

## Missing Data Guidance

缺本地数据时，优先按仓库真实约定回报：

- `trade_cal`, `basic`, `daily_kline`, `adj_factor`, `daily_basic`, `stock_st`, `suspend_d`, `stk_limit`, `index_daily`, `index_weight`, `industry`, `ci_member`, `fut_basic`, `fut_daily`, `fut_holding`, `fut_wsr`, `fut_settle`, `fut_mapping`, `ft_limit`, `fut_monthly`, `fut_index_daily`, `fut_weekly_detail`, `opt_basic`, `opt_daily`
  - 使用 `uv run python main.py sync --table <table>`
- `universe`
  - 使用 `uv run python main.py build-universe`
- `fut_weekly`
  - 本地查询接口存在，但当前仓库里的 `sync --table` 选项没有暴露 `fut_weekly`
  - 不要承诺 `uv run python main.py sync --table fut_weekly` 这条命令可直接使用
  - 报告为当前仓库限制，并说明只有在本地已经有 `futures/fut_weekly` 数据时查询才会成功

## Defaults

- “最近走势”: 优先用本地最近 20 个交易日；如果本地覆盖范围不明，先做小查询或让用户给日期。
- “这段时间”: 在已知本地覆盖范围时，默认近 3 个月。
- “今年以来”: 用当年 1 月 1 日到本地最新可用日期。
- “复权行情”: 默认 `pro_bar(..., adj="qfq")`，除非用户明确要 `hfq` 或不复权。
- “行业”: 默认申万体系；只有用户明确要求时才切到中信映射。

## Output Contract

除非用户只要原始数据，否则输出至少包括：

1. 一句话结论。
2. 实际使用的本地接口和日期范围。
3. 关键字段、表或指标。
4. 限制说明：缺同步表、空结果、非交易日、接口未实现，或只是本地快照。

## Empty Result Handling

空 DataFrame 不等于程序报错。优先解释这些原因：

- 对应表尚未同步；
- 请求的是非交易日；
- 标的在该时段未上市、未挂牌或不在样本内；
- 过滤条件过窄；
- 当前仓库并没有实现这个本地接口。

## Known Repo Caveats

- `fut_weekly` 的查询接口已经在 `zer0share.api.LocalPro` 暴露，但当前 CLI 的 `sync --table` 可选项没有它。
- `pro_api()` 默认会读 `config/settings.toml`；在新工作树里，这个文件可能还没创建。
- 缺表时，底层仓库通常会抛出 `FileNotFoundError`，而且错误消息里会附带建议命令；优先复述真实提示。