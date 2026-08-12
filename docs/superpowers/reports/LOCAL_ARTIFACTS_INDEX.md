# 本地审计产物索引

记录日期：2026-08-12

下列文件保留在受保护的原 dirty 工作树同名相对路径中，仅供本机审计追溯，不进入 Git。时间来自产物内 `generated_at`；缺失时记录观察到的文件修改时间（UTC）。SHA-256 针对冻结现场的原文件字节。

| 相对路径 | 用途与结果摘要 | 生成/观察时间 | 字节 | SHA-256 |
|---|---|---:|---:|---|
| `docs/superpowers/reports/2026-08-10-stock-st-phase1-holes-reconstruction.json` | BaoStock/ST 空洞重建实验明细；验证未形成 25 日全市场完整性证明，不可生产使用 | 2026-08-10T21:02:49 | 4,048,696 | `1cf43c30a6b558eeceedc9d3c563feb62115be0225172bfeff8c68118353bddd` |
| `docs/superpowers/reports/a_share_research_certification/pre_build_audit.json` | A 股研究股票池构建前本地审计 | 2026-08-11T06:05:27Z（观察） | 931,470 | `d7f013eb8fa302829ad95337790f7cd84eb23f200f515fd6b05945025d7a1809` |
| `docs/superpowers/reports/tushare_daily_20090105_20161230/availability_audit.json` | 历史日频可用性机器审计；最终端到端结论仍为 FAIL | 2026-08-11T04:15:26.611234+00:00 | 29,377 | `4b2e13a7dae17d7d5042c7af25d8b882c1dd706a20b3b719ec5e59f0af0bc071` |
| `docs/superpowers/reports/tushare_daily_20090105_20161230/dry_run.json` | 当时历史回补 dry-run 逐项明细；不能替代当前数据认证 | 2026-08-11T03:51:45.651707+00:00 | 4,404,321 | `3b11a86a8e9bc4f4aa357604283c126190ae97d2c38399b49f7d5d9675147b91` |
| `docs/superpowers/reports/tushare_daily_20090105_20161230/publish.json` | 当时历史发布/复用明细；只作历史证据 | 2026-08-11T03:55:35.604891+00:00 | 1,038,709 | `dfc4cbe802671c87c65f93610130741808673bc49393f1e7f2c1c9ca28f592ea` |
| `docs/superpowers/reports/tushare_daily_20090105_20161230/request_ledger.jsonl` | 当时逐请求成功、空结果与失败尝试追加台账 | 2026-08-11T03:51:45Z（观察） | 782,322 | `e34dce91a2916b6ba13d54155d9eb5f815e38621c4dd1a21362b52b18ae5af6c` |
| `docs/superpowers/reports/tushare_daily_20090105_20161230/sw_history_audit.json` | 申万历史成员 staging 与本地快照差异；冲突时不覆盖 | 2026-08-11T03:59:22.585166+00:00 | 1,749 | `dc30f7601a182645e3ce75330363296939cb5f13ece1c1d3d6b457e1712d38fa` |
| `scripts/899_polluted_days.json` | 899 个受历史 ST 缺口影响日期的本地清单；不作为代码或配置加载 | 2026-08-10T12:41:59Z（观察） | 10,788 | `c58431c3dc377b4dd069252aaf1bb96955ac23dc5e8ace583ce89e6e42aa0df8` |

新加固工具可能生成的 `publish_ledger.jsonl` 同样被精确忽略；本任务没有运行真实 publish，因此冻结现场中不存在该文件。
