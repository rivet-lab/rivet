# YAML Config Guide

> **📌 The exhaustive, always-current field reference is generated from the code:
> [config-reference.md](config-reference.md)** — rendered from `rivet schema config`
> (the schemars-derived JSON Schema), so it cannot drift and needs no manual
> verification. **This page is the guide**: the same options with defaults,
> rationale, and worked examples. For the guaranteed-current field/type/enum list,
> trust the generated reference.

The most-used options, grouped by section, with the *why* and examples.

---

## Root

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `source` | object | **yes** | Database connection and global tuning |
| `exports` | list | **yes** | One or more export definitions |
| `notifications` | object | no | Slack / webhook notification settings |

---

## `source`

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `type` | `postgres` \| `mysql` \| `mssql` \| `mongo` \| `oracle` | **yes** | — | Database type. `mssql` = SQL Server (URL scheme `sqlserver://`); `mongo` = MongoDB (URL scheme `mongodb://`, see [mongodb.md](mongodb.md)); `oracle` = Oracle Database (URL scheme `oracle://…/SERVICE`, see [oracle.md](oracle.md)). |
| `url` | string | one of url/url_env/url_file or structured | — | Full connection URL (`postgresql://` / `mysql://` / `sqlserver://` / `mongodb://` / `oracle://`) |
| `url_env` | string | | — | Env var name containing the URL |
| `url_file` | string | | — | Path to file containing the URL; a relative path is read beside the config file, whatever directory rivet starts from |
| `host` | string | for structured | — | Database hostname |
| `port` | integer | no | `5432` (PG) / `3306` (MySQL) / `1433` (MSSQL) / `27017` (MongoDB) / `1521` (Oracle) | Database port |
| `user` | string | for structured | — | Database user |
| `password` | string | no | — | **Not recommended** — plaintext; see [Credentials & plan artifacts](#credentials--plan-artifacts) below |
| `password_env` | string | no | — | Env var name containing the password (recommended) |
| `database` | string | for structured | — | Database name |
| `tuning` | object | no | — | Global tuning (see [tuning.md](tuning.md)) |
| `tls` | object | no | — | Transport security (see [TLS](#tls) below). Omit → plaintext + WARN log. |

**Connection approaches** (mutually exclusive):

1. **URL-based**: provide exactly one of `url`, `url_env`, or `url_file`
2. **Structured**: provide `host`, `user`, `database` (+ optional `port`, `password`/`password_env`)

### TLS

| Field | Type | Default | Description |
|---|---|---|---|
| `mode` | `disable` \| `require` \| `verify-ca` \| `verify-full` | `verify-full` | Enforcement level (mirrors libpq `sslmode` semantics) |
| `ca_file` | string | — | PEM CA certificate for private trust stores. It is the only trust anchor on Postgres, MySQL, SQL Server and MongoDB (libpq `sslrootcert` semantics: a certificate the system store trusts but this CA did not sign is refused); a relative path is read beside the config file |
| `accept_invalid_certs` | boolean | `false` | Dangerous — disables certificate verification. Only honored when explicitly `true`. |
| `accept_invalid_hostnames` | boolean | `false` | Dangerous — disables hostname (SAN/CN) verification. Only honored when explicitly `true`. |

Example (production):

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tls:
    mode: verify-full
    ca_file: /etc/ssl/certs/rds-ca-2019-root.pem
```

Example (local dev only — no TLS):

```yaml
source:
  type: mysql
  host: 127.0.0.1
  port: 3306
  user: dev
  password_env: DEV_PWD
  database: rivet
  tls: { mode: disable }       # explicit opt-out — silences the plaintext WARN
```

Example (SQL Server — `sqlserver://` scheme, port 1433):

```yaml
source:
  type: mssql
  url_env: MSSQL_URL           # sqlserver://user:pass@host:1433/database
  tls:
    ca_file: /etc/ssl/certs/your-sql-server-ca.pem   # private CA, or:
    # accept_invalid_certs: true                      # self-signed dev cert
```

SQL Server always encrypts the login handshake, so TLS is on regardless; the
`tls:` block only controls how the server certificate is trusted. Supported
export modes and types are listed in [compatibility.md](compatibility.md#sql-server-mssql--current-scope).

When `tls:` is omitted entirely, Rivet connects without TLS and emits a WARN so you notice. See [reference/compatibility.md](compatibility.md) for which servers ship TLS-ready and Rivet's dev-environment defaults.

### Credentials & plan artifacts

A `PlanArtifact` (produced by `rivet plan`) is designed to be committed / reviewed; it **must not** carry plaintext credentials. Rivet enforces ADR-0005 **PA9** (`SourceConfig::redact_for_artifact`):

- `password:` field → always stripped from the artifact (set to `None`).
- `url:` containing `scheme://user:pass@…` → userinfo rewritten to `REDACTED`.
- `password_env` / `url_env` / `url_file` → preserved as **references** so apply-time can re-resolve against the apply-environment.

When redaction runs, `rivet plan` logs:

```
WARN plan 'orders': plaintext credentials stripped from artifact —
     apply time must have equivalent env/file-based auth available
```

**Recommendation**: use `password_env` (or `url_env`) everywhere; only use plaintext `password:` for one-off local scripts. See [ADR-0005 PA9](../adr/0005-plan-apply-contracts.md#pa9--artifact-credential-redaction-acr).

---

## `exports[]`

Each entry in the `exports` list defines one export job.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `name` | string | **yes** | — | Unique identifier for this export. State is keyed by it together with the source: in one state database, exports of one source need different names, and a run refuses progress stored under its name for another table (`RIVET_STATE_CURSOR_STREAM_MISMATCH`). Two configs over two databases may use one name; the columns `on_schema_drift` compares with are kept per source and destination, so the first run after either changes has nothing to compare with |
| `query` | string | one of query/query_file/table/tables | — | Inline SQL SELECT query |
| `query_file` | string | | — | Path to `.sql` file (relative to config dir) |
| `table` | string | | — | Whole-table shortcut (`name` or `schema.table`) — enables PK auto-chunking; required for `chunk_by_key` / `chunk_size_memory_mb` |
| `tables` | list | | — | CDC only (`mode: cdc`): capture several tables through one change stream (one slot/binlog connection); rejected at config load for batch exports (batch is one query/table per export). Mutually exclusive with `table:`; not supported for SQL Server |
| `mode` | `full` \| `incremental` \| `chunked` \| `time_window` \| `cdc` | no | `full` | Export mode. `cdc` = log-based change data capture ([cdc.md](cdc.md)). MongoDB supports `full` + `cdc` only (a document store has no chunked/incremental/time_window). |
| `format` | `parquet` \| `csv` | **yes** | — | Output format |
| `compression` | `zstd` \| `snappy` \| `gzip` \| `lz4` \| `none` | no | `zstd` | Compression codec (low-level; prefer `compression_profile`) |
| `compression_level` | integer | no | codec default | Compression level (low-level; prefer `compression_profile`) |
| `compression_profile` | `none` \| `fast` \| `balanced` \| `compact` | no | — | High-level preset — overrides `compression` and `compression_level`. See [Compression profiles](#compression-profiles) below. |
| `destination` | object | **yes** | — | Where to write output (see below) |
| `verify` | `size` \| `content` | no | `size` | Integrity depth required of `--validate`. `content` checks every part's MD5 against the store's listing (no download) and **fails** validation for any part only size-verified — e.g. a GCS or Azure part too large to upload in one request (see [Verification depth](#verification-depth) for the way out). On a local or S3 destination `--validate`, `--reconcile` and `rivet validate` refuse it (`RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE`). See [Verification depth](#verification-depth) below. |
| `skip_empty` | boolean | no | `false` | Record a 0-row batch run as `skipped` instead of `success` (no file is written for 0 rows either way; a full load then keeps the previous data). Not read by `mode: cdc` |
| `max_file_size` | string | no | — | Split output: `"256MB"`, `"1GB"`, etc. |
| `upload_parallelism` | integer | no | `1` | How many finished files of one read are uploaded at once, at most 16. It helps an export that makes several files (`max_file_size`) and a store that answers slowly; every worker of `parallel` uploads its own files this way |
| `wave` | integer | no | — | Advisory execution wave (1 = highest priority, runs first). Written by `rivet plan` from the source-aware prioritization score ([ADR-0006](../adr/0006-source-aware-prioritization.md)); consumed by `rivet apply <config>`, which runs exports wave-by-wave in ascending order (no `wave:` runs last). Hand-editable; a later `rivet plan` refreshes it. |
| `parallel_safe` | boolean | no | — | Whether this export is cheap enough (cost class `Low`, < ~100K rows, and not `isolate_on_source`) to run concurrently with its wave-mates under `rivet apply --parallel-export-processes`. Written by `rivet plan`; a heavier export runs alone in its wave (it already chunk-parallelizes internally). Hand-editable. |
| `meta_columns` | object | no | — | Extra columns added to output |
| `quality` | object | no | — | Data quality checks |
| `tuning` | object | no | — | Per-export tuning overrides |
| `source_group` | string | no | — | Logical group for shared source capacity (replica, host). Drives campaign-level warnings in `rivet plan` (advisory only — ADR-0006) |
| `reconcile_required` | boolean | no | `false` | Advisory hint: treat this export as reconcile-sensitive in planning, independent of the `--reconcile` CLI flag (ADR-0006, Epic C) |
| `columns` | map | no | — | Per-column type overrides (see below) |
| `on_schema_drift` | `warn`\|`continue`\|`fail` | no | `warn` | Policy when structural schema drift is detected (see below) |
| `shape_drift_warn_factor` | float | no | `2.0` | Warn when a string/binary column's max byte length grows beyond `N × stored_max`. Set to `0` to disable shape tracking. |
| `parquet` | object | no | — | Parquet row group tuning (Parquet format only). See [Parquet row group tuning](#parquet-row-group-tuning) below. |

### Compression profiles

`compression_profile` is the recommended way to pick a codec. It maps to a `(codec, level)` pair and takes precedence over any `compression` / `compression_level` fields.

| Profile | Codec | Level | Best for |
|---|---|---|---|
| `none` | no compression | — | Debug, local scratch, fast iteration |
| `fast` | snappy | — | Backfills, pilot runs, low-CPU environments |
| `balanced` | zstd | 3 | **Default for production** — good ratio, moderate CPU |
| `compact` | zstd | 9 | Storage- or network-cost-sensitive pipelines |

```yaml
exports:
  - name: events
    format: parquet
    compression_profile: balanced    # zstd level 3
    destination: { type: local, path: ./out }
```

If you need a specific codec that is not covered by the presets, use `compression` + `compression_level` directly and omit `compression_profile`.

---

### Verification depth

`verify` controls how thoroughly `--validate` (and `rivet validate`) checks each
part at the destination:

- **`size`** (default) — confirm each part exists at its recorded `size_bytes`,
  plus manifest self-consistency and `_SUCCESS`. Content is also MD5-checked for
  free whenever the store surfaces a checksum in its listing, but a part without
  one is accepted as size-only.
- **`content`** — require every part's content MD5 to match the store's listing
  checksum (no download). Any part that could only be size-verified **fails**
  validation with an actionable message. Refused up front on local and S3 (below).

How content verification works: Rivet computes each part's MD5 before upload and
records it in the manifest; GCS and Azure compute their own for a part uploaded
as a single PUT and return it in object listings. `--validate` compares the two
with **no download**. Parts large enough to stream as multipart / block-list get
no checksum, and neither does S3 (its ETag is not an MD5 under SSE-KMS / SSE-C, so
rivet does not trust it) or local FS. `rivet load` compares the size and, where
listed, the MD5 of each part the same way before it writes, and refuses a part that
was changed after its run (`RIVET_LOAD_RUN_NOT_LOADABLE`). Under `verify: content` on GCS / Azure, set
`destination.oneshot_budget_mb` (default 64 MB) comfortably above your part size:
the budget is shared by concurrent uploads, so a part one-shots only if it fits
what is free at that moment.

**Limitation: a part that does not fit that budget has no MD5 in the listing**, so
`verify: content` cannot pass for it. `rivet run --validate` writes the data and
then fails with `RIVET_VERIFY_CONTENT_UNMET` (exit 3), an incremental cursor stays
where it was, and `rivet validate` fails the same way. This is not refused up
front, because the part size is known only once the part is written. The way out,
any one of:

- raise `destination.oneshot_budget_mb` above the size of the parts uploading at
  once, and run the export again;
- lower the export's `max_file_size` so each part fits the budget, and run the
  export again;
- set `verify: size`; `rivet validate` then passes on the parts already there.

A local or S3 destination can never meet `verify: content`. There `rivet run
--validate` / `--reconcile` is refused before anything is extracted, and `rivet
validate` (`--depth sample` or `full`) before anything is verified, with
`RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE` (exit 1). `rivet check` warns about the
export. A run without `--validate` / `--reconcile` and `rivet validate --depth
light` are unaffected. Set `verify: size` to validate such an export.

The run report and `rivet validate` show coverage explicitly, e.g.
`3 verified (2 md5, 1 size-only)`.

---

### Parquet row group tuning

Parquet row groups affect memory usage during write, compression ratio, and downstream query performance (predicate pushdown, column skipping). When `parquet:` is omitted, a group ends at 1,048,576 rows or once the file writer holds 64 MB for it, whichever comes first.

```yaml
exports:
  - name: events
    format: parquet
    parquet:
      row_group_strategy: auto          # auto | fixed_rows | fixed_memory
      target_row_group_mb: 128          # target Arrow buffer size per group (auto + fixed_memory)
      max_row_group_mb: 256             # optional upper bound (all strategies)
```

| Field | Type | Default | Description |
|---|---|---|---|
| `row_group_strategy` | `auto` \| `fixed_rows` \| `fixed_memory` | `auto` | How to determine row group size |
| `row_group_rows` | integer | — | Exact rows per group; used with `fixed_rows` only |
| `target_row_group_mb` | integer | `128` | Target Arrow buffer per group in MB; used with `auto` and `fixed_memory`. The group also ends once the file writer holds 64 MB for it, or the target when that is below 64 or above 128 |
| `max_row_group_mb` | integer | — | Hard upper bound on group memory in MB (all strategies): lowers the computed row count, and ends the group once the file writer holds this much |

| Strategy | Behavior |
|---|---|
| `auto` | Estimates row width from schema column types, computes rows-per-group to hit `target_row_group_mb`. Narrow tables get large groups; wide tables get smaller groups. |
| `fixed_rows` | Use `row_group_rows` exactly. Simple and deterministic, but does not adapt to row width. |
| `fixed_memory` | Same math as `auto` (target / estimated row bytes), but the strategy name is explicit in logs. |

**Examples:**

```yaml
# Auto-tune for a wide JSON table — groups sized to ~64 MB
parquet:
  row_group_strategy: auto
  target_row_group_mb: 64
  max_row_group_mb: 128

# Fixed row count — useful when downstream tooling requires exact group sizes
parquet:
  row_group_strategy: fixed_rows
  row_group_rows: 500000
```

> **Note:** `rivet plan` shows the selected strategy and target in the Format section when `parquet:` is configured.
>
> **`rivet init` auto-generates this block** for chunked exports and large full-mode tables, pre-selecting `target_row_group_mb: 64` for wide schemas (≥ 5 text/JSON/bytea columns) and `128` for narrow ones.

---

### `exports[].on_schema_drift` — schema drift policy

Controls what Rivet does when it detects a structural change in the output schema (column added, removed, or retyped) compared to the snapshot stored from the previous run.

| Value | Behavior |
|---|---|
| `warn` | **(default)** Log a warning, store the new schema fingerprint when the run ends clean, and continue the run. |
| `continue` | Silently accept — store the new schema when the run ends clean, no log output. |
| `fail` | Abort the run with exit code 4 (the schema-drift exit class). The schema store is **not** updated, so the next run will detect the same change again. |

Under `warn` and `continue` the observed schema is held and stored only when the run ends clean (batch and CDC alike): a run refused after the drift check, by a coded stop or any later failure, leaves the stored schema as it found it, so the retry warns about the same drift again and stores it once it succeeds.

A CDC export stops on one kind of new column under every value of this setting: one that gave the rows that were there before values nobody can tell the stream (an identity, a generated value, a default the login may not read). A plain default is read from the source and reaches those rows. See [a column added with a default](cdc.md#a-column-added-with-a-default).

`fail` is useful in CI pipelines where schema changes must be reviewed before the new shape is exported downstream.

```yaml
exports:
  - name: orders
    on_schema_drift: fail
```

Under `fail` the columns are compared when the run opens, before a row is read, so a refused run writes no file and moves no cursor; `rivet check`, `rivet doctor` and `rivet plan` give the same refusal. A table altered while it is being read is caught after the read, when its files are already written (no cursor advance or manifest commit occurs). When the stored columns cannot be read, `fail` refuses with `RIVET_STATE_RECORD_UNREADABLE`, because there is nothing to compare with; `warn` and `continue` log it and go on. Re-run after confirming the schema change is intentional, or switch to `warn` to accept it.

---

### `exports[].columns` — per-column type overrides

Override the Arrow type Rivet infers for a specific column. Useful when:
- a `NUMERIC` / `DECIMAL` column has no explicit precision/scale in the source schema (beyond `rivet init`'s default `decimal(38,18)` placeholder), or
- you need a narrower precision for BigQuery NUMERIC compatibility.

```yaml
columns:
  <column_name>: <type>          # applies to every captured table with the column
  "<table>.<column>": <type>     # applies to ONE table, wins over the bare key
```

Supported override types: `decimal(p,s)` / `numeric(p,s)` (both precision and
scale required; precision > 38 produces `Decimal256`), integer widths
(`smallint`/`int`/`bigint`/`int16`/`int32`/`int64`), floats
(`real`/`float4`/`double`/`float8`), `bool`, `text`/`string`/`varchar`,
`uuid`, `json`/`jsonb`, `date`, the `timestamp*` family (naive / `tz` /
`_ns` variants), and binary (`bytea`/`binary`/`varbinary`/`blob`).

Overrides apply to **batch and CDC identically** (the same resolution
surface). Key shapes: a bare column name applies to every captured table that
has the column — on a multi-table CDC export that means ALL of them; a
qualified `"table.column"` key targets one table and **wins** over the bare
key there. A qualified key naming a table the export does not capture — or
used on a query-shaped export — is a config error at load. A key that names no
column of any table it applies to stops `check`, `doctor`, `plan` and `run` with
`RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN` before anything is written; remove the key
when the column is dropped from the source.

Example:

```yaml
exports:
  - name: orders
    query: "SELECT id, amount, fee FROM orders"
    format: parquet
    destination:
      type: local
      path: ./out
    columns:
      amount: decimal(18,2)
      fee: decimal(18,6)
```

**`rivet init` generates these automatically.** When introspecting a table, `rivet init` reads `numeric_precision` and `numeric_scale` from `information_schema.columns`. If both are present, it emits a concrete override (`decimal(p,s)`). If the column is unbounded (`NUMERIC` without explicit precision), `rivet init` emits a **working default** `decimal(38,18)` plus a **`# REVIEW:`** YAML comment — the config header adds a **`# NOTE:`** line, and `rivet init -o …` prints a stderr reminder so you tighten precision when you know the real domain rules:

```yaml
    columns:
      price: decimal(38,18)  # REVIEW: DDL has no numeric(p,s); edit to the real decimal(p,s) …
```

Type overrides are applied at export time and are reflected in `rivet check --type-report` output.

---

A PostgreSQL type with no Arrow representation is not refused: rivet reads it as the server's own text (`col::text`) and delivers a `Utf8` column. The geometric types, `tsvector`, `tsquery`, `inet`, `cidr`, `macaddr`, `money` and the range types are covered by live cells that compare the delivered text with the server's. Extension types (PostGIS `geometry` and `geography`, `hstore`) take the same path, which an offline test pins; no live cell reads them, because the test stand has no PostGIS. For a PostGIS column that text is the extension's own output (hex-encoded EWKB). To receive another form, select it in a `query`:

| PostgreSQL type | Delivered without a `query` | In a `query`, for another form |
|---|---|---|
| `geometry`, `geography` (PostGIS) | the server's text (EWKB hex) | `ST_AsText(col) AS col` for WKT, `ST_AsBinary(col) AS col` for WKB |
| `hstore` | the server's text | `hstore_to_json(col)::text AS col` for JSON text |
| `tsvector`, `tsquery`, `point`, `line`, `polygon`, etc. | the server's text | `col::text AS col` is what rivet already does |

Example, WKT for a PostGIS column:

```yaml
exports:
  - name: locations
    query: >
      SELECT id, name, ST_AsText(geom) AS geom_wkt
      FROM locations
    format: parquet
    destination:
      type: local
      path: ./out
```

Rivet exports the WKT text as a `Utf8` (string) column. Downstream tools (DuckDB, GeoPandas, QGIS) can reconstruct geometry from WKT.

MySQL spatial columns (`GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION`) need no workaround: rivet delivers them as a `Utf8` column holding the lowercase hex of the standard WKB, in batch and CDC. A value with an SRID other than 0 is refused with `RIVET_SOURCE_VALUE_UNREPRESENTABLE`; declare the column `binary` in `columns:`, or select `ST_AsBinary(col)` and `ST_SRID(col)` in the query. A spatial column declared `text` is delivered as that same hex and one declared `binary` as MySQL's internal bytes; any other declaration (`json`, a number) is refused with `RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` (exit 1) before any write. See [type-mapping.md](../type-mapping.md).

---

### Mode-specific fields

**Incremental** (`mode: incremental`):

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `cursor_column` | string | **yes** | — | Primary progression column. Must be **strictly per-row-distinct and monotonically increasing** — resume uses `WHERE cursor > last_value`, so rows that *tie* on the high-watermark value and become visible after it is passed are skipped. A low-resolution `updated_at` (second granularity) can tie; prefer a sequence/identity id or a sub-value-unique timestamp. See [semantics.md → Known non-guarantees](../semantics.md#known-non-guarantees). With a date/time cursor and no `settle`, a re-update with an equal timestamp and a late commit are lost (the run exits 0); `settle` is the remedy, and `rivet check` and `rivet run` warn when it is missing. In any other mode it is not used: every command that reads the config warns about it, and the export reads by its own mode. |
| `cursor_fallback_column` | string | when `coalesce` | — | Fallback column used when primary is `NULL`. Only valid with `incremental_cursor_mode: coalesce` |
| `incremental_cursor_mode` | `single_column` \| `coalesce` | no | `single_column` | `coalesce` progresses on `COALESCE(primary, fallback)`. See [modes/incremental-coalesce.md](../modes/incremental-coalesce.md) and [ADR-0007](../adr/0007-cursor-policy-contracts.md). |
| `settle` | object | no | — | Hold rows back until they stop changing: `{ after: 1h }` ages the cursor itself, `{ after: 1h, column: server_time }` ages another date/timestamp column. A row exports only once it is older than `after` (`s`/`m`/`h`/`d`) by the source clock. See [modes/incremental.md § Settle window](../modes/incremental.md#settle-window). |

**Chunked** (`mode: chunked`):

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `chunk_column` | string | yes* | — | Numeric or date/timestamp column to partition by. *Required unless `chunk_by_key` is set (mutually exclusive). |
| `chunk_by_key` | string | yes* | — | Single index-backed UNIQUE NOT NULL column for **keyset (seek)** pagination — the source-safe shape for tables with no single-integer PK (UUID / string / composite). Requires the `table:` shortcut; mutually exclusive with `chunk_column`. See [chunked modes](../modes/chunked.md) and [ADR-0020](../adr/0020-pg-uuid-pk-chunking-asymmetry.md). |
| `chunk_size` | integer | no | `100000` | Rows per chunk (numeric mode), or page size for keyset. Ignored when `chunk_count` is set. Must be from 1 to 9223372036854775807 (`RIVET_CONFIG_MODE_SETTING_INVALID` for 0, `RIVET_CONFIG_VALUE_OUT_OF_RANGE` above). |
| `chunk_size_memory_mb` | integer | no | — | Target memory budget per chunk in MB; `chunk_size` is derived from a per-engine row-size estimate, clamped to `[10000, 5000000]` rows. Works on **PostgreSQL, MySQL and SQL Server** (PG: `pg_relation_size / reltuples`; MySQL: `information_schema` `AVG_ROW_LENGTH` with InnoDB overflow correction; SQL Server: no estimate, falls back to 512 B/row with a warning). Requires the `table:` shortcut, mutually exclusive with an explicit non-default `chunk_size:`. |
| `chunk_count` | integer | no | — | Divide the column range into exactly this many equal chunks. `chunk_size` is computed dynamically from `min`/`max`. Must be from 1 to 9223372036854775807 (`RIVET_CONFIG_CHUNK_COUNT_INVALID` for 0, `RIVET_CONFIG_VALUE_OUT_OF_RANGE` above). Mutually exclusive with `chunk_by_days`. |
| `chunk_by_days` | integer | no | — | Enable date chunking: window size in days. Mutually exclusive with `chunk_count`. |
| `parallel` | integer | no | `1` | Concurrent workers of the export, at most 64; each holds its own source connection |
| `chunk_dense` | boolean | no | `false` | **Removed.** `true` is refused at config load (it skipped or duplicated rows under concurrent writes); use `chunk_by_key` or `chunk_column`. |
| `chunk_checkpoint` | boolean | no | `false` | Persist per-chunk progress for resume |
| `chunk_max_attempts` | integer | no | — | Max retry attempts per chunk |

**Time-window** (`mode: time_window`):

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `time_column` | string | **yes** | — | Timestamp column to filter on |
| `time_column_type` | `timestamp` \| `unix` | no | `timestamp` | Column type |
| `days_window` | integer | **yes** | — | Rolling window size in days |

---

## `exports[]` — value-based partitioning

Splits a `full`, `chunked` or `incremental` export's rows into Hive-style
`col=value/` destination sub-folders by a date column. See [partitioning.md](../partitioning.md).

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `partition_by` | string | no | — | Date/timestamp column to bucket rows by. Requires a `{partition}` token in `destination.path`/`prefix`. NULLs → `col=__HIVE_DEFAULT_PARTITION__/`. Not compatible with `mode: time_window`, `mode: cdc`, `chunk_by_key`, a `load:` block (per-export or top-level), or a MongoDB source. |
| `partition_granularity` | `day` \| `month` \| `year` | no | `day` | Bucket width. |

---

## `exports[].meta_columns`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `exported_at` | boolean | `false` | Add `_rivet_exported_at` column (Timestamp UTC; one value captured at sink construction and shared by every batch/row that sink writes — effectively one value per export run in single mode, per chunk (or keyset page) in multi-part modes. It differs between two runs over the same rows, and so do the part bytes and `content_fingerprint`; every other column is identical) |
| `row_hash` | boolean or list of column names | `false` | Add `_rivet_row_hash` column — lower 64 bits of `xxHash3-128`, written as `Int64` for fast `PARTITION BY` / `JOIN`. `true` hashes every column; a list (`row_hash: [id, status, updated_at]`) hashes exactly those columns in that order and records the covered set in the run manifest. Deterministic across runs; distinguishes NULL from empty string. |

---

## `exports[].quality`

| Field | Type | Description |
|-------|------|-------------|
| `row_count_min` | integer | Fail if fewer rows exported |
| `row_count_max` | integer | Fail if more rows exported |
| `null_ratio_max` | map (column → float) | Fail if null ratio exceeds threshold; each threshold is a number from 0 to 1, else `RIVET_CONFIG_VALUE_OUT_OF_RANGE` |
| `unique_columns` | list of strings | Fail if values are not unique |
| `unique_max_entries` | integer | Cap on distinct values tracked per column during uniqueness checks. When reached, a `Warn` is emitted and checking stops for that column; duplicates already found before the cap still fail the run. Prevents unbounded memory growth on high-cardinality columns (UUIDs, email addresses, event IDs). |

The rules are graded once over the whole export: a run continued after a crash reads the earlier Parquet parts back for `null_ratio_max` and `unique_columns` (CSV parts end it with `RIVET_RUN_QUALITY_UNVERIFIED`), and `apply --pool --split` grades all units together.

Uniqueness tracking uses typed xxHash3-64 internally — numeric and binary columns are hashed directly from raw bytes without string formatting. `unique_max_entries` is the primary knob to control memory on very large tables.

Example:

```yaml
quality:
  row_count_min: 100
  null_ratio_max:
    email: 0.05          # email must be <5% null
  unique_columns:
    - id
    - email
  unique_max_entries: 1000000   # stop after 1M unique values; warn if limit hit
```

**Without `unique_max_entries`** — tracking is unbounded. Safe for tables with hundreds of thousands of rows; may use significant RAM on tables with tens or hundreds of millions of distinct values.

**With `unique_max_entries`** — tracking stops at the limit and the run summary shows a warning. Duplicates found before the limit still fail the run; ones past it go unseen. Use when you want a best-effort uniqueness check without memory risk.

---

## `exports[].destination`

The complete per-backend field list (`local` / `s3` / `gcs` / `azure` / `stdout`)
is in the generated [config-reference.md](config-reference.md) (section
`exports[].destination`). Per-backend setup, auth flows, and permissions:
[destinations/](../destinations/) — [local](../destinations/local.md) ·
[s3](../destinations/s3.md) · [gcs](../destinations/gcs.md) ·
[azure](../destinations/azure.md) · [stdout](../destinations/stdout.md), plus the
[cloud auth matrix](../cloud-auth.md).

### A relative `path` is anchored to the config file

A relative local `path` (`./output/orders`) names the directory beside the config file, whatever directory rivet is started from: `rivet run -c /etc/rivet/rivet.yaml` from a cron entry and from a shell in `/home/op` both deliver to `/etc/rivet/output/orders`, where the state (`.rivet_state.db`) and a `cdc.checkpoint` already live. Every command resolves it the same way, once, when the config is loaded: `run`, `plan`/`apply`, `validate`, `reconcile`, `repair`, `state`, `doctor` and `load`.

Before 0.32 the path was relative to the working directory, so only a run started outside the config's directory lands elsewhere now; a cursor stored by such a run continues under the anchored path. While the working-directory place still holds the export's files (its `manifest.json`) and the directory beside the config holds none, every command is refused with `RIVET_DEST_RELATIVE_PATH_MOVED` (exit 5) naming both directories: move the files beside the config (or remove them if nothing needs them any more), or make the path absolute. This covers the directories of a `{date}` or `{export}` path, of the partitions of a `partition_by` export and of a change stream, not only a `manifest.json` in the directory itself. A path that should not move with the config is written absolute.

### Path and prefix placeholders

The `path` (local) and `prefix` (S3 / GCS) fields support template placeholders, substituted when the export runs. A plan sealed by `rivet plan` keeps `{date}` as written and `rivet apply` resolves it to the UTC day it runs on; `rivet plan --date YYYY-MM-DD` freezes that day into the plan instead.

| Placeholder | Value |
|---|---|
| `{date}` | UTC date as `YYYY-MM-DD` |
| `{export}` | Export name from config |
| `{table}` | Alias for `{export}` |
| `{run_id}` | The run's unique id — substituted only by `rivet validate --run-id`, which re-targets validation at that run's prefix. `run` and `apply` resolve destinations without a run id, so the token is always left verbatim there and the destination open fails fast rather than aliasing to an unintended prefix (and `rivet load` refuses a `{run_id}` prefix outright — it cannot know which run's output to load). |

```yaml
destination:
  type: s3
  bucket: my-data
  prefix: exports/{date}/{export}/
  region: us-east-1
```

With an export named `orders` running on 2026-05-14, this resolves to `exports/2026-05-14/orders/`.

A token is replaced wherever it stands in the finished text, also inside a name: a table called `t{date}`, or an export of that name behind `{export}`, is written to `t2026-05-14`. rivet has no way to write such a token literally, so give the directory of such an export a name without one.

### Give every export a directory of its own

A destination directory keeps one `manifest.json` and one `_SUCCESS`, and both describe one export. `rivet init` writes a directory per table (`./output/orders/`, `./output/users/`). In a config written or edited by hand, end `path:` or `prefix:` with `/{export}/`.

rivet does not refuse two exports that deliver to one directory, in one config or in two. Their files do not overwrite each other, but `manifest.json` and `_SUCCESS` describe the export that finished last. So `_SUCCESS` can be there although the other export failed, `rivet validate` checks one export against the manifest of the other, `rivet run --resume` of the export that finished first is refused, and so is `rivet load` of the directory. Two runs of one export wait for each other through the state database; runs of two exports write at the same time. Letter case matters too: `Orders` and `orders` are one directory on the usual filesystems of macOS and Windows.

Moving an export that keeps a cursor to a directory of its own needs a full pass, see below.

For an export that continues from a stored cursor (`incremental`, `keyset_incremental`, MongoDB `resume`), the destination and the `format` are compared between runs. The destination is compared as written, with the placeholder in place: `exports/{date}/{export}/` is the same destination on every day. A fixed folder in the place of `{date}` is another destination, unless the folder is a day (`YYYY-MM-DD`) that the config now spells as `{date}`; `{export}` and the export's own name are one place. Another bucket, `path` or `prefix`, another store or another `format` is refused (`RIVET_STATE_CURSOR_DESTINATION_MISMATCH`, exit 5), because the new location would hold only the rows past the cursor: restore the setting to continue, or run `rivet state reset -c <config> --export <name>` for a full pass delivered where the config points now. A value that comes from `${VAR}` is compared after substitution, so a destination that should change from run to run is spelled with `{date}`.

A run of such an export that reads no row checks that its source still holds one at or past the stored cursor. When it does not, the export is refused (`RIVET_STATE_CURSOR_PAST_SOURCE`, exit 5): the table was emptied, refilled with lower cursor values, or its newest rows were deleted, and rows below the cursor would never be delivered. `rivet check` and `rivet plan` refuse it too. If only the newest rows were deleted, `rivet state accept -c <config> --export <name>` moves the cursor back to the newest row left. If the table was refilled, `rivet state reset -c <config> --export <name>` starts over with a full pass, and a `rivet load` of it replaces the warehouse rows that have the same key; to keep those, give the export another name, a destination and a warehouse table of its own first. A filter that hides the newest row does not stop a `query:` that reads one table, because the table itself is asked. Not noticed: a refill that already reached past the cursor before the next run; and an emptied source of a `query:` that reads more than one table, or whose cursor column is not a column of that table.

A cursor and an interrupted checkpointed run are also tied to the source they were read from. A run whose source key (`engine://host:port/database`, credentials and query left out) holds no progress for the export, while another source key of the same export holds a cursor or an interrupted run that delivers to the same destination, is refused (`RIVET_STATE_CURSOR_SOURCE_RESPELLED`, exit 5): it is the same server reached under another address, and the run would read the whole table again beside the rows already delivered. `rivet state accept -c <config> --export <name>` moves the progress onto the source key the config names now; `rivet state accept` followed by `rivet state reset -c <config> --export <name>` starts the export over for two different servers that share a destination. `rivet plan` and `rivet apply <plan>` refuse the same way. A source with a destination of its own is never compared with another.

Releases up to 0.34.0 cut the source key wrongly from a URL whose password holds `;pwd=` or `;password=`, and from a PostgreSQL URL with a raw `/`, `?` or `#` in the password and an `@` in the query. An export of such a URL that holds a cursor or an interrupted run stops once with the same code after the update; `rivet state accept` moves both and the next run continues, also when the password was percent-encoded, changed or moved to the structured fields first. A URL whose raw `@`, `/`, `?` or `;` lets it be read as two different servers is refused (`RIVET_CONFIG_SOURCE_URL_INVALID`, exit 1): percent-encode them in the user and the password, or use the structured fields.

A cursor is held under the export's `name:` as well. A run of an export that holds no progress, while a name the config no longer declares holds a cursor for the same rows of the same source delivered to the same destination, is refused (`RIVET_STATE_EXPORT_RENAMED`, exit 5): the export was renamed, and the run would read the whole table again beside the rows the old name delivered. `rivet state accept -c <config> --export <new name>` moves the progress to the new name; `rivet state accept` followed by `rivet state reset -c <config> --export <new name>` starts over over an emptied destination; or put the old name back. Two cases have only the old name, or a destination of its own for a full pass: an export with `partition_by`, whose progress is held per partition, and a `query:` export of a config with a `load:` block, because `rivet load` names its warehouse table after the export and the new table would miss the rows below the cursor. A destination that spells `{export}` or `{table}` is another place under another name, so such a rename delivers the whole table there and is not refused. A rename made together with an edit of the query or of the destination is not noticed.

A run of such an export over a state database that has no record of it reads the manifests at the destination first. When one of a successful run of this export names a cursor, the run is refused (`RIVET_STATE_PROGRESS_LOST`, exit 5): the state was lost or is another one, and the run would read the whole table again beside the rows already there. Put the state database back; or `rivet state accept -c <config> --export <name>` takes the cursor from the newest such manifest and the next run continues from it; or empty the destination, or name another, for a full pass. `state accept` does not do this for an export with `partition_by`, nor in a config with a `load:` block, because the ledger that vouched for the warehouse table was lost too: `rivet load` refuses that table, and once it is dropped only a full pass fills it again. The manifests are looked for where today's run delivers: under a `{date}` destination a state lost since yesterday is not noticed, nor is one whose staged files `cleanup_source` has removed.

---

## `notifications`

| Field | Type | Description |
|-------|------|-------------|
| `slack` | object | Slack notification config |

### `notifications.slack`

| Field | Type | Description |
|-------|------|-------------|
| `webhook_url` | string | Slack incoming webhook URL |
| `webhook_url_env` | string | Env var containing webhook URL |
| `on` | list | Events to notify on: `failure`, `schema_change`, `degraded` |

`failure` is sent whenever an export of `rivet run`, or of `rivet apply` over a config, ends with a non-zero exit:
the read failed, a check after the read did (`--validate`, `--reconcile`, `quality:`, a missing
`_SUCCESS`, a state database that did not take the end of the run), or the export was refused before it
began, a second run beside a live one (exit 2) included. A run stopped before any export began, by a state
database that cannot be opened for example, sends one message that names every export. Nothing is sent for
a config that cannot be loaded, a process that was killed, or `rivet apply` of a plan file.

Example:

```yaml
notifications:
  slack:
    webhook_url_env: SLACK_WEBHOOK
    on: [failure, schema_change]
```

---

## Environment variable interpolation

Any string value can reference environment variables:

```yaml
source:
  url: "postgresql://${DB_USER}:${DB_PASS}@${DB_HOST}:5432/mydb"
```

A placeholder is replaced by one value, and the value never changes the config around it: a password with `: `, ` #`, a quote or a line break is that password, and a value such as `text, id: text` or `[a, b]` is one string, not a second key or a list. A placeholder that stands alone without quotes keeps the type YAML gives its value (`parallel: ${WORKERS}` is a number, `null` is no value); in quotes it is text. A value its place cannot hold is refused with `RIVET_CONFIG_VALUE_OUT_OF_RANGE`; write that key's value in double quotes. A placeholder inside a YAML comment is not processed, so its variable need not be set.

The config text is substituted once: a value that itself holds `${...}`, such as a password, is used as it is. The URL that `url_env`, `url_file` or `url_secret` names is substituted once too, so write a literal `${` inside its password as `%24%7B`. The values of `password_env` and `password_secret` are never substituted.

## Query parameters

Queries can use `${key}` placeholders filled by `--param key=value`:

```yaml
exports:
  - name: filtered
    query: "SELECT * FROM orders WHERE region = '${region}'"
```

```bash
rivet run --config export.yaml --param region=us-east
```

A placeholder is filled from `--param` first, then from the environment variable of the same name; one that neither supplies stops the command before anything runs.

For an export that stores a cursor (`incremental`, keyset), the query is compared between runs as written, with the placeholder in place: another value of `${region}` continues from the stored cursor, and which rows that leaves undelivered is yours to decide. An edit of the query text around the placeholder is refused like any other edit (`RIVET_STATE_CURSOR_STREAM_MISMATCH`; see [`rivet state accept`](cli.md#rivet-state-accept)).
