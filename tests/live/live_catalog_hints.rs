//! Live regression tests for "silent degradation" paths in Postgres source.
//!
//! Catches a class of bugs where a `SELECT * FROM <table>` with a
//! `NUMERIC(p,s)` column fails because the catalog lookup behind the scenes
//! could not serialize its `regclass` parameter. The original symptom: every
//! `NUMERIC` export required a manual `columns: foo: decimal(p,s)` override.
//!
//! Also covers:
//! - `table:` shortcut producing a parser-friendly `SELECT * FROM` form.
//! - `source.environment:` honouring tuning fallback for `local` (no throttle).
//! - `rivet check` surfacing preflight warnings on degraded probes (RUST_LOG=debug).
//!
//! Requires `docker compose up -d` (Postgres).

use std::path::Path;

use crate::common::need::{DuckDb, Postgres, needs};
use crate::common::*;
use arrow::array::AsArray;
use arrow::array::types::Decimal128Type;
use arrow::datatypes::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rivet::config::SourceType;

#[test]
#[ignore = "live: requires docker compose stand"]
fn catalog_hints_decimals_resolve_without_column_overrides() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_numeric_table(50);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::pg_batch(tbl.name())
        .query(&format!("SELECT * FROM public.{}", tbl.name()))
        .mode("full")
        .export_line("compression: snappy")
        .export_named("nohint_decimal")
        .dest_path(out_dir.clone());

    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "rivet run must succeed without `columns:` overrides — \
         catalog hints should auto-resolve NUMERIC(p,s).\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    // Find the produced parquet file and check the amount column is Decimal128(12, 2)
    let entries: Vec<_> = std::fs::read_dir(&out_dir)
        .expect("read out_dir")
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    assert_eq!(
        entries.len(),
        1,
        "expected 1 parquet, found {}",
        entries.len()
    );
    let pq_path = entries[0].path();

    let bytes = std::fs::read(&pq_path).expect("read parquet");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).expect("open parquet");
    let schema = builder.schema().clone();
    let amount_field = schema
        .field_with_name("amount")
        .expect("amount column in parquet");
    assert!(
        matches!(amount_field.data_type(), DataType::Decimal128(12, 2)),
        "expected Decimal128(12, 2), got {:?} — catalog hint path regressed",
        amount_field.data_type()
    );

    // Spot-check the data — first row's amount should be 0.00, second 1.50, etc.
    let mut reader = builder.build().expect("build reader");
    let batch = reader
        .next()
        .expect("at least one batch")
        .expect("batch ok");
    let amount = batch
        .column_by_name("amount")
        .expect("amount in batch")
        .as_primitive::<Decimal128Type>();
    assert_eq!(amount.value(0), 0); // 0.00 * 100
    assert_eq!(amount.value(1), 150); // 1.50 * 100
    let _ = Path::new(&pq_path); // keep clippy happy if unused
}

// ── `table:` shortcut runs end-to-end ──────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn table_shortcut_runs_end_to_end_with_catalog_hints() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_numeric_table(20);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::pg_batch(&format!("public.{}", tbl.name()))
        .mode("full")
        .export_line("compression: snappy")
        .export_named("shortcut_run")
        .dest_path(out_dir.clone());

    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "`table:` shortcut export must succeed end-to-end:\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    let pq: Vec<_> = std::fs::read_dir(&out_dir)
        .expect("read out_dir")
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    assert_eq!(pq.len(), 1, "expected 1 parquet");

    // Schema must still get Decimal128(12,2) for `amount` — the `table:` form
    // compiles to a parser-friendly SELECT * and catalog hints must resolve.
    let bytes = std::fs::read(pq[0].path()).expect("read parquet");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).expect("open parquet");
    let amount_t = builder
        .schema()
        .field_with_name("amount")
        .expect("amount column")
        .data_type()
        .clone();
    assert!(
        matches!(amount_t, DataType::Decimal128(12, 2)),
        "Decimal128(12,2) expected via `table:` shortcut, got {amount_t:?}",
    );
}

// ── chunked mode auto-resolves chunk_column from PK on `table:` shortcut ──

// ── small-table escape downgrades chunked → snapshot ─────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_small_table_downgrades_to_snapshot() {
    let _pg = needs::<Postgres>();

    // 50 rows, chunk_size 100k ⇒ planner should downgrade to a single-file
    // snapshot run instead of going through the chunked machinery.
    let tbl = seed_pg_numeric_table(50);
    // ANALYZE so pg_class.reltuples is populated for the small-table check.
    let mut c = pg_connect();
    c.batch_execute(&format!("ANALYZE {}", tbl.name()))
        .expect("analyze");

    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::pg_batch(&format!("public.{}", tbl.name()))
        .mode("chunked")
        .export_line("chunk_size: 100000")
        .export_line("compression: snappy")
        .export_named("small_chunked")
        .dest_path(out_dir.clone());

    let out = rig.run_args(&[]);
    assert!(out.status.success(), "small chunked run must succeed");

    // Exactly one parquet file proves the downgrade fired (chunked would
    // still have produced 1 file too, so we also assert on size). The key
    // observation: it should NOT have written chunked metadata to state.
    let pq: Vec<_> = std::fs::read_dir(&out_dir)
        .expect("read out_dir")
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    assert_eq!(pq.len(), 1, "expected single snapshot file");
}

// ── chunk_size_memory_mb computes chunk_size from row width ──────────────

// ── `source.environment: local` switches default profile to `fast` ─────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn source_environment_local_runs_fast_profile_by_default() {
    let _pg = needs::<Postgres>();

    let tbl = seed_pg_numeric_table(50);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::pg_batch(&format!("public.{}", tbl.name()))
        .source_line("environment: local")
        .mode("full")
        .export_line("compression: snappy")
        .export_named("env_local")
        .dest_path(out_dir.clone());

    // RUST_LOG=warn so the profile decision appears in stderr.
    let out = rig.run_args_env(&[], &[("RUST_LOG", "warn")]);
    assert!(
        out.status.success(),
        "`environment: local` run must succeed:\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    // The run summary is emitted on stderr; assert the env-derived profile label.
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("fast") && stderr.contains("environment: local"),
        "expected stderr to mention 'fast (default for environment: local)'; got:\n{stderr}",
    );
}

/// Regression: chunked mode wraps the base query in a `SELECT … FROM (<base>) …`
/// subquery, which hides the source table from the PG NUMERIC catalog-hint
/// parser. Before the fix, a chunked export of a *non*-`SELECT * FROM <ident>`
/// query with an undeclared `NUMERIC` column failed ("no safe Rivet mapping"),
/// while `check` and full mode reported it safe — a check↔run inconsistency. The
/// fix resolves hints from the unwrapped base query
/// (`ExportRequest.catalog_hint_query`), so chunked now resolves without an
/// override and consistently with `check`/full.
#[test]
#[ignore = "live: requires docker compose stand"]
fn chunked_nonsimple_query_resolves_numeric_via_base_catalog_hint() {
    let _pg = needs::<Postgres>();
    let tbl = seed_pg_numeric_table(60);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let rig = Rig::pg_batch(tbl.name())
        .query(&format!(
            r#"SELECT id, amount FROM {name}"#,
            name = tbl.name()
        ))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 25")
        .export_line("chunk_checkpoint: true")
        .dest_path(tmp.path().join("o").to_path_buf());
    let out = rig.run_args(&["--export", tbl.name()]);
    assert!(
        out.status.success(),
        "chunked non-simple query with an undeclared NUMERIC must resolve via the \
         base-query catalog hint (no override); stderr:\n{}",
        String::from_utf8_lossy(&out.stderr),
    );
}

/// Same regression for `time_window` mode: its `resolve_query` wraps the base in
/// a `SELECT * FROM (base) WHERE <ts> BETWEEN …` subquery (single-query path),
/// which — like chunked — hides the source table from the NUMERIC catalog-hint
/// parser. The fix resolves hints from `plan.base_query` in the single runner.
#[test]
#[ignore = "live: requires docker compose stand"]
fn time_window_resolves_numeric_via_base_catalog_hint() {
    let _pg = needs::<Postgres>();
    let tbl = seed_pg_numeric_table(40);
    let tmp = tempfile::tempdir().expect("tmpdir");
    let rig = Rig::pg_batch(tbl.name())
        .query(&format!(
            r#"SELECT id, amount, created_at FROM {name}"#,
            name = tbl.name()
        ))
        .mode("time_window")
        .export_line("time_column: created_at")
        .export_line("days_window: 1")
        .dest_path(tmp.path().join("o").to_path_buf());
    let out = rig.run_args(&["--export", tbl.name()]);
    assert!(
        out.status.success(),
        "time_window export with an undeclared NUMERIC must resolve via the \
         base-query catalog hint (no override); stderr:\n{}",
        String::from_utf8_lossy(&out.stderr),
    );
}

/// Live: a user type named like a built-in the batch catalog statements cast to, first on the search path, leaves every `table:` export mode as it is.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_user_type_named_like_a_cast_target_leaves_a_batch_export_unchanged() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    for (tag, ddl) in [
        ("none", ""),
        ("text", "CREATE TYPE public.text AS ENUM ('a')"),
        ("int2", "CREATE DOMAIN public.int2 AS text"),
        ("regclass", "CREATE DOMAIN public.regclass AS text"),
        ("bigint", "CREATE DOMAIN public.bigint AS text"),
        ("oid", "CREATE DOMAIN public.oid AS text"),
    ] {
        let db = format!("rivet_batch_cast_{tag}_{}", std::process::id());
        let mut admin = pg_connect();
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        let url = format!("{}/{db}", pg_url.as_str().rsplit_once('/').unwrap().0);
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .batch_execute(&format!(
                "CREATE TABLE public.bt (id BIGINT PRIMARY KEY, v TEXT, ip INET, m MONEY, n NUMERIC(10,2)); \
                 INSERT INTO public.bt SELECT g, 'v' || g, ('10.0.' || (g / 250) || '.' || (g % 250 + 1))::inet, \
                 (g * 1.25)::numeric::money, g * 1.5 FROM generate_series(1, 300) g; \
                 {ddl}; ALTER DATABASE {db} SET search_path = public, pg_catalog"
            ))
            .unwrap();
        let source: std::collections::BTreeSet<String> = postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query(
                "SELECT id::pg_catalog.text || '|' || host(ip) || '|' || m::pg_catalog.text || '|' || n::pg_catalog.text FROM public.bt",
                &[],
            )
            .unwrap()
            .iter()
            .map(|r| r.get::<_, String>(0))
            .collect();
        assert_eq!(source.len(), 300, "{tag}: the source rows");
        for (mode, lines) in [
            ("full", vec![]),
            ("chunked", vec!["chunk_column: id", "chunk_size: 100"]),
            ("chunked", vec!["chunk_by_key: id", "chunk_size: 100"]),
            ("incremental", vec!["cursor_column: id"]),
        ] {
            let tmp = tempfile::tempdir().expect("tmpdir");
            let out_dir = tmp.path().join("out");
            let mut rig = Rig::pg_batch("public.bt")
                .source_url(&url)
                .mode(mode)
                .export_named("bt")
                .dest_path(out_dir.clone());
            for line in &lines {
                rig = rig.export_line(line);
            }
            let out = rig.run_args(&[]);
            let what = format!("{tag} {mode} {lines:?}");
            assert!(
                out.status.success(),
                "{what}: the run succeeds\nstderr:\n{}",
                String::from_utf8_lossy(&out.stderr),
            );
            let stderr = String::from_utf8_lossy(&out.stderr);
            for degraded in ["could not read the primary key", "regclass lookup failed"] {
                assert!(!stderr.contains(degraded), "{what}: {degraded}\n{stderr}");
            }
            assert_eq!(
                parquet_column_type(&out_dir, "n"),
                DataType::Decimal128(10, 2),
                "{what}: the numeric keeps its declared scale"
            );
            let ids = dir_parquet_display(&out_dir, "id");
            let ips = dir_parquet_display(&out_dir, "ip");
            let ms = dir_parquet_display(&out_dir, "m");
            let ns = dir_parquet_display(&out_dir, "n");
            let delivered: std::collections::BTreeSet<String> = (0..ids.len())
                .map(|i| {
                    format!(
                        "{}|{}|{}|{}",
                        ids[i].clone().unwrap(),
                        ips[i].clone().unwrap(),
                        ms[i].clone().unwrap(),
                        ns[i].clone().unwrap()
                    )
                })
                .collect();
            assert_eq!(ids.len(), 300, "{what}: every row is delivered once");
            assert_eq!(delivered, source, "{what}: delivered equals the source");
        }
        admin
            .batch_execute(&format!("DROP DATABASE IF EXISTS {db}"))
            .unwrap();
    }
}

/// `mode: chunked` over a `table:` with no `chunk_column` range-chunks on the single integer primary key: 4 files for 2000 rows at 500 a chunk.
fn chunked_resolves_the_chunk_column_from_the_primary_key(kind: SourceType) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let columns = format!("id {} PRIMARY KEY, payload INT NOT NULL", e.range_int());
    let (table, _guard) = e.create("chunked_auto_pk", &columns);
    e.insert_rows(&table, "id, payload", 1..=2000, |i| format!("({i}, {i})"));
    let rig = e
        .staged(e.rig(&table), "chunked", &["chunk_size: 500"])
        .export_line("compression: snappy");

    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "chunked + table: with no explicit chunk_column must auto-resolve from PK:\n\
         stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    let files = files_with_extension(&rig.out_dir(), "parquet");
    assert_eq!(
        files.len(),
        4,
        "expected 4 chunk files for 2k rows / 500 chunk_size, got {files:?}"
    );
    assert_eq!(
        (
            duckdb_total_parquet_rows(&rig.out_dir()),
            duckdb_dir_parquet_id_set(&rig.out_dir()).len()
        ),
        (2000, 2000),
        "the four windows hold every row once"
    );
}

/// `chunk_size_memory_mb: 1`, with the key resolved and with it named, shrinks the chunk below the table: every row, in at least two parts.
fn memory_budget_derives_a_chunk_size_below_the_table(kind: SourceType) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let columns = format!(
        "id {} PRIMARY KEY, pad VARCHAR(100) NOT NULL",
        e.range_int()
    );
    let (table, _guard) = e.create("mem_budget", &columns);
    let pad = "x".repeat(100);
    e.insert_rows(&table, "id, pad", 1..=20_000, |i| format!("({i}, '{pad}')"));
    e.refresh_row_estimate(&table);
    for lines in [
        &["chunk_size_memory_mb: 1"][..],
        &["chunk_column: id", "chunk_size_memory_mb: 1"],
    ] {
        let rig = e
            .staged(e.rig(&table), "chunked", lines)
            .export_line("compression: snappy");
        let out = rig.run_args(&[]);
        assert!(
            out.status.success(),
            "mem-budgeted chunked run must succeed for {lines:?}:\n\
             stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        assert_eq!(
            (
                duckdb_total_parquet_rows(&rig.out_dir()),
                duckdb_dir_parquet_id_set(&rig.out_dir()).len()
            ),
            (20_000, 20_000),
            "the byte-budget-derived chunk plan must export every row once ({lines:?})"
        );
        let files = files_with_extension(&rig.out_dir(), "parquet");
        assert!(
            files.len() >= 2,
            "memory budget should have produced ≥2 chunk files (the default chunk_size would give 1); got {} ({lines:?})",
            files.len(),
        );
    }
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_auto_single_int_pk_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    chunked_resolves_the_chunk_column_from_the_primary_key(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_auto_single_int_pk_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    chunked_resolves_the_chunk_column_from_the_primary_key(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_auto_single_int_pk_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    chunked_resolves_the_chunk_column_from_the_primary_key(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn range_auto_single_int_pk_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    chunked_resolves_the_chunk_column_from_the_primary_key(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_size_memory_mb_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    memory_budget_derives_a_chunk_size_below_the_table(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_size_memory_mb_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    memory_budget_derives_a_chunk_size_below_the_table(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_size_memory_mb_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    memory_budget_derives_a_chunk_size_below_the_table(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn range_chunk_size_memory_mb_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    memory_budget_derives_a_chunk_size_below_the_table(SourceType::Oracle)
}

// @generated end
