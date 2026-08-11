# tacolake 日频不可变发布

## 数据流

`zer0share` 先按既有授权数据源完成日频同步和股票池构建。发布器随后：

1. 只读预检六个 Raw 日频分区和六个 Derived 股票池分区；
2. 校验日期、Schema、主键、跨表证券覆盖和股票池上界；
3. 以同盘硬链接复用上一活动版本的不可变历史文件；
4. 排他复制当天十二个新分区，不覆盖旧文件；
5. 在 `data/releases/a-share-daily-v1` 写运行时发布证据；
6. 最后原子替换运行时活动指针。

旧发布继续指向旧 Raw/Derived 根目录，因此显式锁定旧版本时不会看到新交易日。
运行时发布和业务数据都位于 `data/`，不得加入 Git。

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
- 已完整发布的同一版本重复执行返回 `reused`。
- 回退只切换活动指针，不删除 Raw、Derived 或旧发布证据。

## 正式调度边界

自动入口 `scripts/run_daily_tacolake_publish.py` 会读取本地 SSE 日历、跳过非交易日、识别已发布日期并自动选择首个无冲突版本号。

晚间任务只有显式增加以下参数才会在原有同步和股票池全部成功后入湖：

```text
--publish-tacolake --tacolake-root D:\tacolake
```

开关默认关闭。正式任务接线必须在功能分支合并、路径复核和用户明确授权后单独执行。
