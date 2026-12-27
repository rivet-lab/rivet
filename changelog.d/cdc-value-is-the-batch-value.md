- **A change stream delivered another value than the batch export of the same row, or refused a value the
  batch export delivers.** An integer past 2^53 under a `float8` override (2^24 under `float4`) was rounded
  on PostgreSQL, MySQL, SQL Server and Oracle. On MySQL, under `text`, a zero or partial date was NULL, a
  `BIT` was `true` or a number and a `FLOAT` `0.1` was `0.10000000149011612`; a double inside a `JSON`
  column was `1e+19` for MySQL's `1e19`, with no override at all. An Oracle `BINARY_FLOAT` `0.1` was
  `0.100000001` under `text` or `float8`, and an Oracle `RAW` under `text` was `\x0f8f` for the batch `0F8F`. A `columns:` key in another case than its column was ignored.
  **Now** the integer is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5), the key with
  `RIVET_CONFIG_COLUMN_OVERRIDE_CASE` (exit 1), and the other values are the batch export's. **What to
  do:** declare a refused integer `decimal(20,0)` or remove its override. A `__changes` table that holds the
  old spellings keeps them; re-baseline the stream if you compare them with new rows.
- **`columns: {c: text}` over a PostgreSQL date, time, timestamp or array, or a SQL Server `datetime2`,
  `datetimeoffset`, `datetime` or `smalldatetime`, stopped every CDC export (exit 1), and an Oracle `DATE`
  only the Julian calendar holds stopped the stream (exit 5).** **Now** the baseline and the stream deliver
  the server's own text, as the batch export does. A PostgreSQL date before year 1 or past year 9999 is
  also delivered by the stream, with or without `text`. **What to do:** nothing.
- **A batch export delivered a PostgreSQL 17 infinite `interval` as a duration of 178956970 years, where
  the change stream delivers `infinity`.** **Now** both deliver `infinity` or `-infinity`. **What to do:**
  nothing.
- **A PostgreSQL `int2vector` or `oidvector` column stopped the change stream (exit 5), while the batch
  export delivers it as a list of integers.** **Now** the stream delivers the same list. **What to do:**
  nothing.
