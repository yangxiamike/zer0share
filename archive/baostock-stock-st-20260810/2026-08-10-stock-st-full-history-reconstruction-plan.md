# `stock_st` 全历史重建计划（接管版）

日期：2026-08-10  
状态：计划已落盘（v2，用户已定起点与数据源策略），待阶段 0 验证后执行  
执行者：Claude Code（接管自 codex，codex 已停）

> v2 变更（用户拍板）：回补起点 = **2009 年**（非 2010）；数据源策略 = **tushare 有就用 tushare，没有就用 baostock**；tushare 有数据的日子不动。

## 1. 背景与问题全貌

Tushare `stock_st` 的历史可信区间只有 **2016-08-09 至今**。核实到的数据事实：

| 期间 | 分区状态 | 处理 |
|---|---|---|
| 2009-10-09 ~ 2016-08-08 | 无/空分区（tushare 源起点 20160809，此前全无） | **baostock 补** |
| 2016-08-09 ~ 2026 | tushare 基本可信，但散布 **25 个空洞**（当天其他表正常，唯独 stock_st 源缺失） | 空洞用 **baostock 补**，其余沿用 tushare |
| 2013 起 | universe 分区共 3302 天，其中 **899 天**对应空 stock_st → ST 股漏入股票池 | stock_st 补完后重建 |

核心结论：25 空日只是冰山一角。要解决「历史无 ST」，需用 baostock 补 2009-2016 全区间 + 25 空洞，再重建 899 天 universe。

数据源混合规则（用户拍板）：**tushare 返回非空 → 直接用；返回空 → baostock 重建，daily_kline 当 oracle 校验完整性**。

## 2. 数据源与不可突破的边界

1. BaoStock 仅用于历史 ST 状态（`isST`），不扩展到行情、财务等表。
2. 本地 `daily_kline` / `suspend_d` / `stock_basic` 用于构造点时活跃证券全集（completeness oracle），不替代 BaoStock `isST` 真值。
3. 空响应、缺行、接口错误、未知 `isST` 一律记 `unknown`，绝不解释为 `isST=0`。
4. 不从 `isST` 伪造 `*ST`、退市风险等细分类。
5. 只读验证阶段不写 `data/`、不写 `db/meta.duckdb`、不改现有 Parquet。正式写入前单独确认。
6. 不读取、打印、写入或提交任何 Token / 账号 / 密码。

## 3. 已完成的接口验证（只读）

- BaoStock `login` / `query_history_k_data_plus` 连通正常。
- 真实 *ST 股（600866.SH）在空日 20160810 返回 `isST=1` ✓
- 停牌股返回当日行：`tradestatus=0` 且带 `isST`（000787.SZ 停牌 3 年仍有 `isST=1`）✓
- 长区间（2010-2013）755 行返回完整，无截断 ✓
- 退市股：2013 年退市的 000787.SZ 在 2010 年数据完整可查；**2003 年退市的 000047.SZ 在 2004 年已查不到** → 极早期退市股是已知边界。
- `query_all_stock` 可按日枚举全市场（3469 只，含指数，需过滤）。

## 4. 执行方法

### 4.1 点时活跃证券全集（completeness oracle）

对每个目标日 `D`，构造应处于上市状态的 A 股证券全集：

```text
active_universe(D) ⊇ {daily_kline 在 D 有行的 code}
                  ∪ {suspend_d(D) 的 code}
                  ∪ {邻日 ST 候选}
```

其中 `daily_kline` 是本地独立 oracle——当日真实交易的证券必须都在查询范围内，防止幸存者偏差。两侧枚举不一致时取并集并记录 `universe_conflict`，不得静默删股。

### 4.2 逐证券、逐日判定

对某证券在某目标日：

- 不在点时上市区间：`not_active`，不进入当日分母；
- 返回精确目标日且 `isST=1`：计入 ST 集合；
- 返回精确目标日且 `isST=0`：明确非 ST；
- 返回精确目标日且 `tradestatus=0`：保留其 `isST`，标记停牌；
- 当日无行、日期错位、未知值、接口失败：`unknown`；
- 不用前/后日状态填补 `unknown`。

### 4.3 逐日守恒校验

```text
active_universe_count = isST1_count + isST0_count + unknown_count
```

某日仅当 `api_error=0`、`unknown=0`、且全集枚举无未解释冲突时，标记为 `full_market_complete`，才可进入正式写入候选。

### 4.4 请求策略

- 每只证券最多调用一次 BaoStock 历史接口，请求区间裁剪到目标日期；
- 字段至少 `date, code, isST, tradestatus`；
- 串行、低压运行，不并发轰炸、不绕限速；
- 临时缓存放系统临时目录，不写仓库。

## 5. 分阶段执行

### 阶段 0：可用性验证（只读，先做）
- 测 tushare 2009 年 `stock_st` 是否有数据；
- 测 baostock 对 2009 年在市股票的查询能力（拿 2009 年存续股票实测）；
- 确认 oracle 起点：`daily_kline` 从 2009-10-09 开始 → 实际回补起点大概率 2009-10。
- 产出：阶段 0 验证报告，明确「2009 年实际能补到几月」。

### 阶段 1：25 空洞重建（最小见效，先验证方法）
- 对象：2016-08-09 ~ 2026 的 25 个 tushare 空洞日。
- 全部用 baostock，daily_kline oracle 守恒校验。
- 输出：逐日重建报告 + ST 集合 SHA-256。
- 验收：25 天全部 `full_market_complete`。

### 阶段 2：主区间回补（用户最初目标，2009 起）
- 对象：2009（起点待阶段 0 确认）~ 2016-08-08。
- 逐日：tushare 空 → baostock 补；oracle 校验 `unknown=0`。
- 已知边界：极早期退市股（baostock 无数据）记 `unknown`，不猜非 ST。

### 阶段 3：重建被污染的 universe
- 对象：899 天（2013-2015 全量 + 25 空洞 + 2016-2021 零散空日）。
- 在 stock_st 回补完成后，用现有 `build_universe` 逻辑重建。

### 阶段 4：正式写入
- 所有 `--apply` 写正式数据前，停下向用户确认一次。
- 写入前记录旧文件存在性、行数、SHA-256；写入后复验。
- 提交审计 + 覆盖清单 + 差异清单报告。

## 6. 验收标准

1. 25 空日 + 09-16 主区间全部达到 `full_market_complete`（`unknown=0`）。
2. 逐日守恒校验通过，ST 集合 SHA-256 可复现。
3. 899 天 universe 重建后，ST 股不再漏入 `univ_trade_base`（抽样复核）。
4. 既有 Tushare 非空分区哈希不变，只新增批准范围的分区。
5. 报告记录来源、映射、差异、失败，可追溯。

## 7. 已知风险

1. 2003 年以前退市的极老股，BaoStock 无历史数据 → `unknown`，可能永远无法 100% 覆盖。
2. BaoStock 与 Tushare 在戴帽/摘帽生效日、退市整理期可能口径不同。
3. 长区间大批量查询有触发限速/失败风险，需断点续跑。
4. 仓库存在用户未提交改动（`universe.py` 等），执行时避开无关文件，不覆盖他人改动。

## 8. 待用户拍板

1. **BaoStock 已安装进 zer0share venv 并修改 `uv.lock` / `pyproject.toml`**（已做，不装无法验证）。是否接受，不接受可回滚。
2. **回补起点 = 2010-01-04**（对齐 stock_st 现有分区起点），不是 2009。
3. 阶段 A 证据通过后，是否继续阶段 B/C/D，还是逐阶段确认。

## 9. 相关文件

- 本文：`docs/superpowers/specs/2026-08-10-stock-st-full-history-reconstruction-plan.md`
- codex 原计划：`docs/superpowers/specs/2026-08-10-baostock-stock-st-backfill-plan.md`
- codex 审阅包：`docs/superpowers/specs/2026-08-10-baostock-stock-st-full-market-validation-review.md`
- 核心代码：`zer0share/schema.py`、`catalog.py`、`universe.py`、`storage.py`、`sync/stock.py`
