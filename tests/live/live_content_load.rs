//! Exports of a clone of the seeded `content_items` under concurrent writes into that clone (ADR-0043 H14 step 4).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::common::need::{Postgres, needs};
use crate::common::*;
use rivet::config::SourceType;
use rivet::source::postgres::PostgresSource;
use rivet::source::{BatchSink, ExportRequest, Source};
use rivet::tuning::{SourceTuning, TuningConfig};
use rivet_core::facade::error::Result;
use rivet_core::facade::types::ColumnOverrides;

/// A sink that counts rows and batch sizes.
struct LoadSink {
    total_rows: usize,
    batch_count: usize,
    min_batch: usize,
    max_batch: usize,
}

impl LoadSink {
    /// An empty count.
    fn new() -> Self {
        Self {
            total_rows: 0,
            batch_count: 0,
            min_batch: usize::MAX,
            max_batch: 0,
        }
    }
}

impl BatchSink for LoadSink {
    fn set_source_cursor(&mut self, _token: String) {}

    fn note_nulled(&mut self, _column: &str, _n: u64) {}

    fn on_schema(&mut self, _: SchemaRef) -> Result<()> {
        Ok(())
    }
    fn on_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let n = batch.num_rows();
        self.batch_count += 1;
        self.total_rows += n;
        self.min_batch = self.min_batch.min(n);
        self.max_batch = self.max_batch.max(n);
        Ok(())
    }
}

/// The server's `checkpoints_req` counter, if it answers.
fn pg_checkpoints_req() -> Option<i64> {
    use postgres::{Client, NoTls};
    let mut c = Client::connect(POSTGRES_URL, NoTls).ok()?;
    c.query_one("SELECT checkpoints_req FROM pg_stat_bgwriter", &[])
        .ok()
        .and_then(|r| r.try_get::<_, i64>(0).ok())
}

/// An export of a `content_items` clone sees exactly the rows of its snapshot while writers update the clone and add rows to it.
#[test]
#[ignore = "live: requires docker compose up -d postgres (content_items pre-seeded by seeds/fixture)"]
fn pg_content_export_under_update_pressure() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let clone = clone_template(SourceType::Postgres, "content_items");
    let table = clone.name().to_string();

    let count: i64 = {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(pg_url.as_str(), NoTls).unwrap();
        c.query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
            .expect("count the clone")
            .get(0)
    };
    assert!(
        count >= 50_000,
        "the content_items clone needs at least 50 000 rows (has {count}): the seed holds 150 000"
    );

    let export_limit = 200_000i64.min(count);
    let ckpt_before = pg_checkpoints_req();

    let stop = Arc::new(AtomicBool::new(false));
    let updates_done = Arc::new(AtomicU64::new(0));
    let stop_w = Arc::clone(&stop);
    let updates_w = Arc::clone(&updates_done);
    let update_sql = format!(
        "UPDATE {table} SET view_count = view_count + 1, updated_at = NOW() \
         WHERE id BETWEEN $1 AND $1 + 199"
    );
    let thread_url = pg_url.clone();
    let writer = std::thread::spawn(move || {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(thread_url.as_str(), NoTls).expect("writer connect");
        let mut base_id: i64 = 1;
        while !stop_w.load(Ordering::Relaxed) {
            let _ = c.execute(&update_sql, &[&base_id]);
            updates_w.fetch_add(200, Ordering::Relaxed);
            base_id = (base_id + 200) % 50_000 + 1;
        }
    });

    let stop_i = Arc::clone(&stop);
    let inserts_done = Arc::new(AtomicU64::new(0));
    let inserts_w = Arc::clone(&inserts_done);
    let add_sql = format!(
        "INSERT INTO {table} \
         (id, title, body, raw_html, author_name, author_email, status, \
          priority, view_count, comment_count, word_count, language) \
         VALUES ($1, 'load_test', 'body', '<p>html</p>', 'tester', \
                 'tester@test.local', 'draft', 0, 0, 0, 0, 'en') \
         ON CONFLICT (id) DO NOTHING"
    );
    let thread_url = pg_url.clone();
    let inserter = std::thread::spawn(move || {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(thread_url.as_str(), NoTls).expect("insert connect");
        let mut id_offset: i64 = 10_000_000;
        while !stop_i.load(Ordering::Relaxed) {
            let _ = c.execute(&add_sql, &[&id_offset]);
            inserts_w.fetch_add(1, Ordering::Relaxed);
            id_offset += 1;
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    std::thread::sleep(Duration::from_millis(800));

    let cfg = TuningConfig {
        adaptive: Some(true),
        batch_size: Some(5_000),
        statement_timeout_s: Some(300),
        ..Default::default()
    };
    let tuning = SourceTuning::from_config(Some(&cfg));

    let started = Instant::now();
    let mut source = PostgresSource::connect(pg_url.as_str()).unwrap();
    let mut sink = LoadSink::new();

    let result = source.export(
        &ExportRequest {
            query: &rivet_core::facade::sql::Statement::in_test(format!("SELECT id, title, status, view_count, updated_at FROM {table} WHERE id <= {export_limit}")),
            catalog_hint_query: None,            incremental: None,
            cursor: None,
            tuning: &tuning,
            column_overrides: &ColumnOverrides::default(),
            page_limit: None,
            base_relation: None,
            upper_bound: None,
            key_rest: &[],
            key_range: false, edge: None, judge: None, },
        &mut sink,
    );

    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let update_count = updates_done.load(Ordering::Relaxed);
    let insert_count = inserts_done.load(Ordering::Relaxed);
    writer.join().expect("update writer panicked");
    inserter.join().expect("insert writer panicked");

    let ckpt_after = pg_checkpoints_req();

    result.expect("export must complete despite concurrent writes");

    eprintln!(
        "\n=== content_items load result ===\n\
         elapsed:        {:.1}s\n\
         exported rows:  {}\n\
         batches:        {}  (min={}, max={})\n\
         updates issued: {}\n\
         inserts issued: {}\n\
         checkpoints_req before: {:?}\n\
         checkpoints_req after:  {:?}\n\
         checkpoint delta:       {}\n\
         ===",
        elapsed.as_secs_f64(),
        sink.total_rows,
        sink.batch_count,
        sink.min_batch,
        sink.max_batch,
        update_count,
        insert_count,
        ckpt_before,
        ckpt_after,
        ckpt_after.unwrap_or(0) - ckpt_before.unwrap_or(0),
    );

    assert_eq!(
        i64::try_from(sink.total_rows).unwrap(),
        export_limit,
        "MVCC violation: exported {} rows, expected exactly {}",
        sink.total_rows,
        export_limit
    );

    assert!(
        sink.batch_count >= (usize::try_from(export_limit).unwrap() / 5_000),
        "too few batches: {} (expected ≥ {})",
        sink.batch_count,
        usize::try_from(export_limit).unwrap() / 5_000
    );
}

/// A full export of a release-size `content_items` clone holds every row of its snapshot while a writer updates the clone.
#[test]
#[ignore = "live+gate-only: slow (~3–5 min), left to the release gate; requires docker compose up -d postgres with content_items seeded"]
fn pg_full_content_export_max_pressure() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let clone = clone_template(SourceType::Postgres, "content_items");
    let table = clone.name().to_string();

    let count: i64 = {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(pg_url.as_str(), NoTls).unwrap();
        c.query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
            .expect("count")
            .get(0)
    };
    assert!(
        count >= 1_000_000,
        "the content_items clone has {count} rows; this pressure test needs >= 1M.\n\
         Seed the release-size fixture first: `make seed-release`.\n\
         The standard `make seed-db` uses 60k (fast for everyday work)."
    );

    let ckpt_before = pg_checkpoints_req();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop);
    let update_sql = format!(
        "UPDATE {table} SET comment_count = comment_count + 1 \
         WHERE id BETWEEN $1 AND $1 + 499"
    );
    let thread_url = pg_url.clone();
    let writer = std::thread::spawn(move || {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(thread_url.as_str(), NoTls).expect("writer");
        let mut base: i64 = 1;
        while !stop_w.load(Ordering::Relaxed) {
            let _ = c.execute(&update_sql, &[&base]);
            base = (base + 500) % 100_000 + 1;
        }
    });

    let cfg = TuningConfig {
        adaptive: Some(true),
        batch_size: Some(10_000),
        statement_timeout_s: Some(600),
        ..Default::default()
    };
    let tuning = SourceTuning::from_config(Some(&cfg));

    let started = Instant::now();
    let mut source = PostgresSource::connect(pg_url.as_str()).unwrap();
    let mut sink = LoadSink::new();
    let result = source.export(
        &ExportRequest {
            query: &rivet_core::facade::sql::Statement::in_test(format!(
                "SELECT id, title, status, view_count, comment_count FROM {table}"
            )),
            catalog_hint_query: None,
            incremental: None,
            cursor: None,
            tuning: &tuning,
            column_overrides: &ColumnOverrides::default(),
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

    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer panicked");

    let ckpt_after = pg_checkpoints_req();
    result.expect("full export must complete");

    eprintln!(
        "\n=== FULL content_items export ===\n\
         elapsed:     {:.1}s\n\
         rows:        {}\n\
         batches:     {}  (min={}, max={})\n\
         ckpt delta:  {}\n\
         ===",
        elapsed.as_secs_f64(),
        sink.total_rows,
        sink.batch_count,
        sink.min_batch,
        sink.max_batch,
        ckpt_after.unwrap_or(0) - ckpt_before.unwrap_or(0),
    );

    let count_after: i64 = {
        use postgres::{Client, NoTls};
        let mut c = Client::connect(pg_url.as_str(), NoTls).unwrap();
        c.query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
            .expect("count after")
            .get(0)
    };
    let exported = i64::try_from(sink.total_rows).unwrap();
    assert!(
        exported >= count,
        "MVCC: exported {exported} but the table held at least {count} before the \
         export began — rows were LOST from the snapshot"
    );
    assert!(
        exported <= count_after,
        "MVCC: exported {exported} but the table held only {count_after} after the \
         export finished — rows were DUPLICATED in the snapshot"
    );
}
