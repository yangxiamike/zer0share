# `stock_status_daily`

`stock_status_daily` is an explicit, additive API for the ST state of stock-date
keys that have a zer0share daily bar. It does not change `stock_st`, its
signature, its fields, or its sparse official-table semantics.

```python
from zer0share import pro_api

pro = pro_api(r"C:\Users\hp\Documents\zer0share\config\settings.toml")
status = pro.stock_status_daily(
    start_date="20100101",
    end_date="20100131",
    fields="trade_date,ts_code,is_st",
)
```

The isolated raw table is also available as `stock_status_vendor`. It contains
only `trade_date`, `ts_code`, and `is_st`, partitioned under
`data/stock/stock_status_vendor/year=YYYY/data.parquet`. It is produced only by
the controlled importer in `scripts/import_stock_status_vendor.py`; it is not a
normal sync job and runtime queries do not read `D:\股票数据`.

For `stock_status_daily`, coverage is read from the independent runtime ledger
`data/stock/stock_status_coverage.json`. Dates before 2016-08-09 are unproven;
from 2016-08-09 through 2026-08-07, all dates except the 25 explicitly listed
audited hole days are proven official coverage. Positive official rows are
`True`; other daily keys on a proven date are `False`. On an unproven or hole
date, a matching vendor row is used. If neither side proves the stock-date key,
`is_st` is `unknown`/null. Missing or invalid ledger data fails closed.
Conflicts are resolved in favor of official `stock_st` and are recorded by the
audit workflow; they are not silently discarded.

Coverage proof and physical integrity are separate. For a requested date that
the coverage ledger proves and that has daily keys, zer0share also verifies the
exact official partition against
`data/stock/stock_status_official_integrity.json`. The frozen evidence records
the partition row count and exact file SHA-256. Missing evidence, a missing
partition, row-count drift, schema drift, or byte-content drift fails closed;
it never converts missing official data to `False` and never enables vendor
fallback. The integrity manifest does not prove coverage and cannot replace the
coverage ledger. The production manifest identity is also frozen in code, so
regenerating a self-consistent manifest after changing historical official data
is rejected rather than silently establishing a new baseline.

Returned fields are `trade_date`, `ts_code`, `is_st`, `st_source`, and
`st_quality`. Use the three-field projection for large panels. The vendor file
only covers stock-date keys present in its source snapshot and is not a
complete replacement for official `stock_st` or a suspension table.
