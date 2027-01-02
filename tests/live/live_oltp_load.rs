//! OLTP load tests — verifies that Rivet exports correctly under concurrent
//! INSERT/UPDATE activity on the same table.
//!
//! These tests start a background writer thread that continuously inserts rows
//! while the main thread drives a Rivet export.  The goal is to confirm:
//!   - The export completes successfully under write pressure.
//!   - Row counts are internally consistent (no partial reads, no crashes).
//!   - Adaptive batch sizing is exercised when `tuning.adaptive = true`.
//!
//! ```text
//! docker compose up -d postgres mysql
//! cargo test --test live_suite -- --include-ignored
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::common::need::{Mysql, Postgres, needs};
use crate::common::*;
use rivet::source::mysql::MysqlSource;
use rivet::source::postgres::PostgresSource;
use rivet::source::{BatchSink, ExportRequest, Source};
use rivet::tuning::{SourceTuning, TuningConfig};
use rivet_core::facade::error::Result;
use rivet_core::facade::types::{ColumnOverrides, RivetType};

/// Column overrides matching the `seed_pg_numeric_table` schema: `amount`
/// is `NUMERIC(12,2)` but `SELECT *` wrapped in a subquery loses precision
/// metadata, so Rivet rejects it. Providing the explicit type unblocks the
/// export under test (the test itself is about retry/streaming behaviour,
/// not about Rivet's NUMERIC-precision inference).
fn amount_override() -> ColumnOverrides {
    let mut o = ColumnOverrides::new();
    o.insert(
        "amount".to_string(),
        RivetType::Decimal {
            precision: 12,
            scale: 2,
        },
    );
    o
}

// ─── Counting sink ─────────────────────────────────────────────────────────

struct CountingSink {
    pub total_rows: usize,
    pub batch_count: usize,
}

impl CountingSink {
    fn new() -> Self {
        Self {
            total_rows: 0,
            batch_count: 0,
        }
    }
}

impl BatchSink for CountingSink {
    fn set_source_cursor(&mut self, _token: String) {}

    fn note_nulled(&mut self, _column: &str, _n: u64) {}

    fn on_schema(&mut self, _: SchemaRef) -> Result<()> {
        Ok(())
    }
    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.batch_count += 1;
        self.total_rows += batch.num_rows();
        Ok(())
    }
}

// ─── Tuning helpers ────────────────────────────────────────────────────────

fn tuning_balanced() -> SourceTuning {
    SourceTuning::from_config(None)
}

fn tuning_adaptive() -> SourceTuning {
    let cfg = TuningConfig {
        adaptive: Some(true),
        batch_size: Some(500),
        ..Default::default()
    };
    SourceTuning::from_config(Some(&cfg))
}

/// The export one cell drives under writes, the writer's pause and the floors the sink must reach.
struct Load {
    query: String,
    tuning: SourceTuning,
    overrides: ColumnOverrides,
    pause: Duration,
    min_rows: usize,
    min_batches: usize,
}

/// Export `load.query` from `source` while `write` inserts a row per pause; it succeeds and reaches the floors.
fn an_export_holds_under_writes(
    source: &mut dyn Source,
    mut write: Box<dyn FnMut() + Send>,
    load: Load,
) {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_writer = Arc::clone(&stop);
    let pause = load.pause;
    let writer = std::thread::spawn(move || {
        while !stop_writer.load(Ordering::Relaxed) {
            write();
            std::thread::sleep(pause);
        }
    });

    let mut sink = CountingSink::new();
    let result = source.export(
        &ExportRequest {
            query: &rivet_core::facade::sql::Statement::in_test(&load.query),
            catalog_hint_query: None,
            incremental: None,
            cursor: None,
            tuning: &load.tuning,
            column_overrides: &load.overrides,
            page_limit: None,
            base_relation: None,
            upper_bound: None,
            key_rest: &[],
            key_range: false,
            edge: None,
            judge: None,
        },
        &mut sink,
    );

    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer thread panicked");

    result.expect("export should succeed under concurrent writes");
    assert!(
        sink.total_rows >= load.min_rows,
        "expected at least {} rows, got {}",
        load.min_rows,
        sink.total_rows
    );
    assert!(
        sink.batch_count >= load.min_batches,
        "expected ≥{} batches, got {}",
        load.min_batches,
        sink.batch_count
    );
}

/// A Postgres writer inserting `amount` rows into `table` from id `first_id` upward.
fn pg_inserts(url: &str, table: &str, first_id: i64, amount: &str) -> Box<dyn FnMut() + Send> {
    let mut client = postgres::Client::connect(url, postgres::NoTls).expect("writer connect");
    let sql = format!(
        "INSERT INTO {table} (id, name, amount, created_at)
         VALUES ($1, 'oltp_row', {amount}, now())
         ON CONFLICT (id) DO NOTHING"
    );
    let mut id = first_id;
    Box::new(move || {
        let _ = client.execute(&sql, &[&id]);
        id += 1;
    })
}

/// A MySQL writer inserting `amount` rows into `table` from id `first_id` upward.
fn mysql_inserts(url: &str, table: &str, first_id: i64, amount: &str) -> Box<dyn FnMut() + Send> {
    use mysql::prelude::*;
    let pool = mysql::Pool::new(url).expect("writer pool");
    let mut conn = pool.get_conn().expect("writer conn");
    let sql = format!(
        "INSERT IGNORE INTO {table} (id, name, amount, created_at)
         VALUES (?, 'oltp_row', {amount}, NOW())"
    );
    let mut id = first_id;
    Box::new(move || {
        let _ = conn.exec_drop(&sql, (id,));
        id += 1;
    })
}

/// The Postgres load over every column of `table`, `amount` typed by override.
fn pg_load(table: &str, tuning: SourceTuning, pause_ms: u64, floors: (usize, usize)) -> Load {
    Load {
        query: format!("SELECT * FROM {table}"),
        tuning,
        overrides: amount_override(),
        pause: Duration::from_millis(pause_ms),
        min_rows: floors.0,
        min_batches: floors.1,
    }
}

/// The MySQL load over the fixture's non-decimal columns of `table`.
fn mysql_load(table: &str, tuning: SourceTuning, pause_ms: u64, floors: (usize, usize)) -> Load {
    Load {
        query: format!("SELECT id, name, created_at FROM {table}"),
        tuning,
        overrides: ColumnOverrides::default(),
        pause: Duration::from_millis(pause_ms),
        min_rows: floors.0,
        min_batches: floors.1,
    }
}

// ─── Postgres OLTP load tests ──────────────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_export_survives_concurrent_inserts() {
    let pg = needs::<Postgres>();
    let tbl = seed_pg_numeric_table(5_000);
    let write = pg_inserts(&pg.url(), tbl.name(), 1_000_000, "1.00");
    let mut source = PostgresSource::connect(&pg.url()).unwrap();
    let load = pg_load(tbl.name(), tuning_balanced(), 2, (5_000, 1));
    an_export_holds_under_writes(&mut source, write, load);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_export_adaptive_under_write_pressure() {
    let pg = needs::<Postgres>();
    let tbl = seed_pg_numeric_table(20_000);
    let write = pg_inserts(&pg.url(), tbl.name(), 2_000_000, "2.00");
    let mut source = PostgresSource::connect(&pg.url()).unwrap();
    let load = pg_load(tbl.name(), tuning_adaptive(), 1, (20_000, 40));
    an_export_holds_under_writes(&mut source, write, load);
}

// ─── MySQL OLTP load tests ─────────────────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_export_survives_concurrent_inserts() {
    let mysql = needs::<Mysql>();
    let tbl = seed_mysql_numeric_table(5_000);
    let write = mysql_inserts(&mysql.url(), tbl.name(), 1_000_000, "1.00");
    let mut source = MysqlSource::connect(&mysql.url()).unwrap();
    let load = mysql_load(tbl.name(), tuning_balanced(), 2, (5_000, 1));
    an_export_holds_under_writes(&mut source, write, load);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_export_adaptive_under_write_pressure() {
    let mysql = needs::<Mysql>();
    let tbl = seed_mysql_numeric_table(20_000);
    let write = mysql_inserts(&mysql.url(), tbl.name(), 2_000_000, "2.00");
    let mut source = MysqlSource::connect(&mysql.url()).unwrap();
    let load = mysql_load(tbl.name(), tuning_adaptive(), 1, (20_000, 40));
    an_export_holds_under_writes(&mut source, write, load);
}
