# tacolake 日频不可变发布

## 数据流

`zer0share` 先按既有授权数据源完成日频同步和股票池构建。发布器随后：

1. 只读预检六个 Raw 日频分区、六个 Derived 股票池分区和 `stock_st` 日证明；
2. 校验日期、Schema、主键、跨表证券覆盖、股票池上界和 ST 物理完整性；
3. 以同盘硬链接复用上一活动版本的不可变历史文件；
4. 排他复制当天十二个新分区，不覆盖旧文件；
5. 对 `stock_basic`、`trade_cal`、申万分类/成员和 `index_weight` 执行下表的差异刷新；
6. 在 `data/releases/a-share-daily-v1` 写运行时发布证据；
7. 最后原子替换运行时活动指针。

旧发布继续指向旧 Raw/Derived 根目录，因此显式锁定旧版本时不会看到新交易日。
运行时发布和业务数据都位于 `data/`，不得加入 Git。

## 18 个数据集的刷新口径

- `stock_basic`：每日 `basic` 同步后的当前态；内容变化才刷新。
- `stock_trade_cal`：8 个交易所当前态/年度日历；逐文件内容变化或新增才刷新，源端缺失父版文件时拒绝发布。
- 六个日频 Raw 与六个 Derived membership：仅新增当日物理分区。
- `index_index_weight`：只复制本地新出现的物理 `index_code/date` 分区；既有日期内容变化时拒绝，绝不前向填充。
- 申万分类和成员：仅在显式行业同步使当前态内容变化时刷新；不伪造日分区。
- vendor ST：每日继承，仍由独立受控导入管理。

manifest、lineage、evidence 和 validation 都为每个数据集记录
`refresh_status=refreshed|inherited` 与刷新策略。无变化文件继续是父 release
的硬链接；空间增量只统计十二个日分区、一个 ST 日证明和真正变化的 reference 文件。
若父 release 早于日证明机制，发布器还会验证并补入源端已经存在但父版缺少的历史日证明；
证明内容变化一律拒绝，不会覆盖父版。

## 手动预检

```powershell
uv run python scripts/publish_daily_tacolake_release.py `
  --lake-root D:\tacolake `
  --source-root C:\Users\hp\Documents\zer0share\data `
  --trade-date 20260811 `
  --release-version 20260811-v2 `
  --dry-run
```

只有预检返回 `status=ready` 后才允许去掉 `--dry-run` 发布。

## 失败与回退

- 任一门禁失败时不更新活动指针，下游继续读取上一活动版本。
- 目标目录或发布版本已存在但没有完整发布清单时拒绝覆盖。
- 已完整发布的同一版本只有在 manifest、validation、quality、数据根和 active 指针均验证通过时返回 `reused`。
- 若 release 已完整 rename 但 active 尚未切换，同版本重跑验证通过后仅修复 active，返回 `recovered_active`。
- 自动入口盘点已占用版本、孤儿 Raw/Derived/release 与 `.staging-*`，分类并给出恢复建议后选择新的 `YYYYMMDD-vN`；不自动删除、覆盖或移动残留。
- 回退只切换活动指针，不删除 Raw、Derived 或旧发布证据。

## 正式调度边界

自动入口 `scripts/run_daily_tacolake_publish.py` 会读取本地 SSE 日历、跳过非交易日、识别已发布日期并自动选择首个无冲突版本号。

晚间任务只有显式增加以下参数才会在原有同步和股票池全部成功后入湖：

```text
--publish-tacolake --tacolake-root D:\tacolake
```

开关默认关闭。正式任务接线必须在功能分支合并、路径复核和用户明确授权后单独执行。
