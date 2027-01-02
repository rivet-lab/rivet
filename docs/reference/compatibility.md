# Database version support

Rivet supports five source engines — **PostgreSQL**, **MySQL**, **SQL Server**,
**MongoDB** and **Oracle Database** — every supported version of which
is listed in the table below.
PostgreSQL and MySQL run the **full end-to-end suite** on each release —
`doctor`, `check`, every export mode (full / incremental / chunked / time_window),
every output format (CSV / Parquet) with every compression codec, `reconcile`,
recovery scenarios, state management, date-chunking, and `rivet init`. The
release gate runs that suite against the **primary targets only** — PostgreSQL 16
and MySQL 8.0 (MySQL 8.4 runs the statement-truth cells). The other versions
share the same code paths and the same Rust driver and YAML configs, but the
gate does not start them: the **Exercised by** column below says, version by
version, whether the release gate, the nightly CI, an operator-run manual matrix
or nothing runs it. `tests/offline/compatibility_doc_guard.rs` fails when a row
claims more than the compose files and the nightly workflow start. The CDC cells of the
gate also run on the newest release of PostgreSQL 14 to 18, MySQL 8.4,
SQL Server 2022, Oracle 26ai and MongoDB 7.0, 8.0 and 8.3 (`cdc_versions` in
`dev/release-oracle/matrix.yaml`), pulled anew by each gate run. **SQL Server** and
**MongoDB** carry their own scope and CI coverage, detailed below.

**MongoDB** (the OSS JSON-blob source — batch + CDC) rides its own dedicated CI
matrix across 4.4 → 8.0, live-tested through the canonical test rig, rather than
the SQL e2e suite above (a document store has no chunked / incremental /
time_window modes). See [mongodb.md](mongodb.md).

## Supported versions

| Engine     | Versions | Exercised by |
|------------|---------:|--------------|
| PostgreSQL |       12 | Manual (`legacy` profile) |
| PostgreSQL |       13 | Manual (`legacy` profile) |
| PostgreSQL |       14 | Manual (`legacy` profile); CDC on its newest release: release gate |
| PostgreSQL |       15 | Manual (`legacy` profile); CDC on its newest release: release gate |
| PostgreSQL |       16 | Release gate (primary target); CDC on its newest release too |
| PostgreSQL |       17 | Not exercised in batch; CDC on its newest release: release gate |
| PostgreSQL |       18 | Manual (`dev/stand`); CDC on its newest release: release gate |
| MySQL      |      5.7 | Manual (`legacy` profile; EOL upstream Oct 2023) |
| MySQL      |      8.0 | Release gate (primary target) |
| MySQL      |      8.4 | Release gate (statement-truth cells; CDC on its newest release) |
| SQL Server |     2022 | Release gate; **GA** (source engine; see scope below) |
| MongoDB    |      4.4 | Nightly (CI matrix) |
| MongoDB    |      5.0 | Nightly (CI matrix) |
| MongoDB    |      6.0 | Nightly (CI matrix) |
| MongoDB    |      7.0 | Release gate (primary target); nightly (CI matrix) |
| MongoDB    |      8.0 | Nightly (CI matrix); CDC on its newest release: release gate |
| Oracle     | 26ai Free (23.26) | Every change: batch, plus bounded CDC to files and into ClickHouse and BigQuery (no continuous CDC; a CDC export under a Snowflake `load:` is refused); see [oracle.md](oracle.md) |
| Oracle     | 21c XE (21.3) | By hand, 2026-12-24: the same batch, CDC and loads |
| Oracle     | 19c | Not verified (no freely pullable image) |

"Primary target" means the version that runs the e2e suite by default in the
local `docker-compose.yaml` top-level `postgres` / `mysql` / `mssql` / `mongo` services.
"Manual" versions run only when an operator starts them: the `legacy` compose
profile (see below) or the version-matrix stand in `dev/stand`
(`python3 -m dev.pytools.legacy_stand`). "Not exercised" versions are listed as
expected to work, and nothing in the repository starts them.

### SQL Server (MSSQL) — current scope

> **Status: GA.** The engine is live-validated and feature-complete for the
> shapes below. The two gaps that formerly held it in Beta are now closed: the
> transitive rustls-webpki advisory (resolved — see below) and `datetimeoffset`
> roundtrip verification, so it is promoted to the same GA bar as PG/MySQL.
>
> **Transitive advisory — RESOLVED.** `tiberius` 0.12 formerly linked `rustls`
> 0.21 → `rustls-webpki` 0.101, carrying CA name-constraint advisories
> (RUSTSEC-2026-0098/0099) and a CRL-parse panic (RUSTSEC-2026-0104). Rather than
> wait for an upstream `tiberius` bump, the driver now uses its `vendored-openssl`
> TLS backend (OpenSSL, statically linked on every platform), so those advisories
> are **out of the dependency tree entirely — not suppressed**. On Linux this
> also unifies the TLS stack with the PG/MySQL drivers (all three link OpenSSL).
> On macOS the stacks differ: PG/MySQL use `native-tls`, which resolves to the
> system SecureTransport framework, while the MSSQL driver statically links
> OpenSSL (SecureTransport cannot complete SQL Server's TDS-wrapped TLS
> handshake). Strict validation (`tls.mode:
> verify-ca | verify-full`) is enforced by OpenSSL and **rejects** a certificate
> that does not chain to the trusted CA — verified live on macOS and Linux
> against a private-CA-configured SQL Server (correct CA connects; wrong CA is
> refused with `certificate verify failed`). `cargo audit` is clean for the MSSQL
> engine. (`native-tls` is deliberately not used: on macOS it resolves to
> SecureTransport, which cannot complete SQL Server's TDS-wrapped TLS handshake.)
>
> **Type fidelity.** `datetimeoffset`, the one type formerly "mapped but not
> roundtrip-verified", is now validated through the DuckDB/ClickHouse Parquet
> oracles (UTC instant + tz-awareness, positive/negative offsets + NULL).

SQL Server is a source engine (`source.type: mssql`, scheme `sqlserver://`,
default port 1433; a bracketed IPv6 host such as `[::1]` needs no port; user, password
and database are percent-decoded), driven by the async `tiberius` client. Supported today:

- **Modes**: `full` / snapshot, `incremental`, `chunked` (range + dense),
  **keyset (seek)** via explicit `chunk_by_key` — the ideal shape for a
  non-integer PK (UUID / string) — and **CDC** (`mode: cdc` / `rivet cdc`,
  reading SQL Server change tables via the Agent capture job; see
  [cdc.md](cdc.md)). The page builder emits the T-SQL
  `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY` clause (T-SQL has no `LIMIT`).
- **Types** (live-validated through the DuckDB + ClickHouse Parquet oracles):
  `int`/`bigint`/`smallint`/`tinyint`, `bit`, `decimal`/`numeric`,
  `real`/`float`, `money`, `date`, `time`, `datetime2`, `nvarchar`/`varchar`/
  `char`, `varbinary`, `uniqueidentifier` (→ native Parquet `LogicalType::Uuid`),
  and `datetimeoffset` (→ `Timestamp(µs, UTC)`, `Timestamp(ns, UTC)` at scale 7 when declared `timestamp_tz_ns`: the offset is applied and the UTC
  instant re-read correctly by the DuckDB/ClickHouse oracles — positive and
  negative offsets and NULL all covered in the type matrix).
- **TLS**: required on the login handshake (SQL Server always encrypts it).
  Set `tls.ca_file:` for a private CA (the only trust anchor), or `tls.accept_invalid_certs: true` for a
  self-signed dev cert.

### Why these versions

- **PostgreSQL 12** — oldest mainstream release still in community support
  (final minor release; community support ended Nov 2024, but many managed
  platforms — RDS, Cloud SQL, Azure Database — continue to ship it).
- **PostgreSQL 13–15** — actively supported by upstream.
- **PostgreSQL 16** — current stable at the time of writing; Rivet's default.
- **MySQL 5.7** — EOL upstream in October 2023 but widely deployed in legacy
  systems; keeping it in the matrix prevents silent breakage for those users.
- **MySQL 8.0** — current stable; Rivet's default.

Older releases (PostgreSQL ≤11, MySQL ≤5.6) aren't tested. They may well work —
Rivet's SQL surface is deliberately narrow — but regressions on them aren't
caught by CI.

## Running the compatibility matrix locally

Bring up every server the matrix covers:

```bash
# Primary versions (PG 16, MySQL 8.0) — plus MinIO and fake-gcs for destinations
docker compose up -d postgres mysql minio fake-gcs

# Legacy versions — opt in via the `legacy` profile
docker compose --profile legacy up -d \
    postgres-12 postgres-13 postgres-14 postgres-15 mysql-57

cargo build --release --bin rivet
```

Ports assigned (none conflict with the primary services):

| Service       | Port |
|---------------|-----:|
| `postgres`    | 5432 |
| `postgres-12` | 5412 |
| `postgres-13` | 5413 |
| `postgres-14` | 5414 |
| `postgres-15` | 5415 |
| `mysql`       | 3306 |
| `mysql-57`    | 3357 |

Then pick one of:

```bash
# Full e2e suite on every version — seeds each DB, then runs
# python3 -m dev.pytools.e2e against it with URLs retargeted via env.
python3 -m dev.pytools.legacy_stand full-matrix

# Just one target
TARGETS="pg-12"     python3 -m dev.pytools.legacy_stand full-matrix
TARGETS="mysql-57"  python3 -m dev.pytools.legacy_stand full-matrix

# Lighter compat smoke (seed + mode sampler + init) — same config, fewer
# assertions; useful when iterating on compat-sensitive code paths.
python3 -m dev.pytools.legacy_stand legacy
```

### How the matrix targets an arbitrary server

`python3 -m dev.pytools.e2e` no longer hardcodes `localhost:5432` / `localhost:3306`.
It reads `RIVET_PG_URL` and `RIVET_MYSQL_URL` from the environment (falling
back to the primary ports if unset), and every e2e YAML uses
`url_env: RIVET_PG_URL` (or `RIVET_MYSQL_URL`). So the same script + configs
drive any target:

```bash
RIVET_PG_URL=postgresql://rivet:rivet@localhost:5412/rivet \
    python3 -m dev.pytools.e2e
```

`python3 -m dev.pytools.legacy_stand full-matrix` does nothing more exotic than:
seed → export those env vars → invoke `python3 -m dev.pytools.e2e`.

## Engine-specific notes

### MySQL 5.7 — one seed

`seeds/mysql.sql` is the one MySQL seed for every MySQL container, 5.7 and 8.x. It uses no window
functions and no CTEs: the view `orders_sparse_for_export` ranks rows with a correlated `COUNT`, and
the row numbers come from a digits cross join. The `mysql-57` service of `docker-compose.yaml` mounts
the same file as `mysql` and `mysql-cdc`.

### MySQL 5.7 — arm64 hosts (Apple Silicon)

There is no official `arm64` image for `mysql:5.7` on Docker Hub. The
`docker-compose.yaml` entry for `mysql-57` pins `platform: linux/amd64` so
Docker Desktop falls back to its amd64 emulator on M-series Macs. Boot is
~2 seconds slower than a native image but otherwise transparent.

### MySQL 5.7 — auth plugin and local clients

MySQL 5.7 defaults to `mysql_native_password`. MySQL 8.0 defaults to
`caching_sha2_password`, and the Homebrew `mysql-client@9` package on macOS
has dropped the plugin library for native_password entirely:

```
ERROR 2059 (HY000): Authentication plugin 'mysql_native_password'
    cannot be loaded: dlopen(...) (no such file)
```

The rust `mysql` crate (version 28, which Rivet depends on) has native_password
built in, so **Rivet itself connects fine**. Only local CLI tools (`mysql`,
`mysqladmin`) may refuse to. When scripts need a reachability probe, they use
a bash `/dev/tcp` test rather than `mysqladmin`:

```bash
if (exec 3<>/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "reachable"
fi
```

### PostgreSQL — no TLS by default

Rivet's `dev/e2e/*.yaml` configs connect without TLS (matches the primary
e2e harness). For production, enable transport security explicitly:

```yaml
source:
  type: postgres
  url_env: DATABASE_URL
  tls:
    mode: verify-full           # disable | require | verify-ca | verify-full
    ca_file: /etc/ssl/certs/rds-ca-2019-root.pem
```

See [config.md](config.md#tls) for the full TLS block. This works against
every supported PostgreSQL version (12+).

### PostgreSQL — rivet reads in UTC

Every PostgreSQL read whose text depends on them runs under `TimeZone = 'UTC'`,
`DateStyle = 'ISO, MDY'`, `IntervalStyle = 'postgres'` and `bytea_output = 'hex'`, whatever the
server, database or role defaults are. That is the export, the bound and count probes of a run,
and the range and plan probes of `check` and `plan`. Stored values are unaffected: a
`timestamptz` is an instant, and a `timestamp` has no zone. What changes is calendar arithmetic inside your own
`query:`. For example, `current_date` and `ts::date` on a `timestamptz` column count days in UTC.
For the server's local day, say so explicitly: `(ts AT TIME ZONE 'Europe/Kyiv')::date`.

rivet sets the four with `SET LOCAL` inside the transaction that reads, on a direct connection
and behind a pooler alike, and sends no session-level `SET`, in a batch run or in `mode: cdc`.
Behind a transaction-mode pooler (pgBouncer, Odyssey) the server connection goes back to the pool with
every setting as rivet found it.

`mode: cdc` reads the slot the same way. A `pgoutput` slot sends binary values, which need no format. Its `test_decoding` reader parses the server's text of
every value, so each read of the slot runs in a transaction of its own that sets the four formats
and `extra_float_digits = 3` with `SET LOCAL`.
A `bit` or `bit varying` column is delivered as the server's text (`110`): the reader unwraps the
decoder's literal `B'110'`.

## What "passes" means per target

Each target in `dev/pytools/legacy_stand.py` runs 83 assertions against its assigned
server. Status reported by the suite:

```
  pg-12: PASS (83 passed, 0 skipped)
  pg-13: PASS (83 passed, 0 skipped)
  pg-14: PASS (83 passed, 0 skipped)
  pg-15: PASS (83 passed, 0 skipped)
  pg-16: PASS (83 passed, 0 skipped)
  mysql-57: PASS (83 passed, 0 skipped)
  mysql-80: PASS (83 passed, 0 skipped)
```

581 assertions total, and a broken compat path surfaces which target(s)
failed and which specific assertion inside. Per-target logs are written to
`/tmp/rivet_full_matrix/<target>.log`.

## Policy

- **Adding a new supported version**: add a service to
  `docker-compose.yaml` under the `legacy` profile, add the port mapping to
  `dev/pytools/legacy_stand.py`, run the matrix, land the PR with the new version
  listed in this page's table.
- **Dropping a version**: remove the service from the compose file, remove
  the target from `dev/pytools/legacy_stand.py`, remove its row from this page,
  and note the change in `CHANGELOG.md`. Dropping a version is a minor-version
  bump (no SemVer guarantees apply to unsupported servers).
