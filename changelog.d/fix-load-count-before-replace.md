- **A whole-table load replaced the table before it compared the row count.** Since the
  whole-table load first shipped, BigQuery overwrote the target and ClickHouse swapped it in
  before the count its runs declare was checked, and ClickHouse counted the Parquet footers, not
  what the server kept. A run that lost a part left a ClickHouse or BigQuery table holding the
  partial new data while the load failed `RIVET_LOAD_COUNT_MISMATCH` (exit 3). **Now** every
  warehouse lands the load beside the target (`<table>__staging` on BigQuery for every load,
  `<table>__rivet_swap` on ClickHouse, the existing staging table on Snowflake), the shared
  driver compares the count the warehouse reports with the count the runs declare, and the
  target is replaced only when they match; on a mismatch the staged table is dropped and the
  target is left as it was. On BigQuery a single-job load now goes through `<table>__staging`
  and `CREATE OR REPLACE TABLE ... CLONE`, as a multi-job load already did. **What to do:**
  nothing; on BigQuery, re-apply table metadata kept outside rivet (description, labels, row
  access policies, table IAM) after a full load, as multi-job loads already required.
