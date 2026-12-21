//! Live: value-based partitioning to object storage (MinIO / fake-gcs),
//! verified end-to-end **with `--reconcile`**.
//!
//! `--reconcile` implies `--validate` (ADR-0013), so a green run proves, per
//! partition: source `COUNT(*)` of that day's rows == exported rows, AND the
//! manifest + `_SUCCESS` at the cloud prefix verify. We then list the bucket to
//! confirm the Hive `created_at=YYYY-MM-DD/` layout actually landed.
//!
//! Self-contained: each test seeds its own small fixture table (a
//! content-items-shaped `id / title / created_at`) and drops it on teardown —
//! it does NOT depend on the heavy pre-seeded `content_items`, which the live
//! CI job deliberately does not seed (`--skip content_export`). Each test is
//! `#[ignore]`.

use std::io::{Read, Write};
use std::net::TcpStream;

use crate::common::need::{Postgres, needs};
use crate::common::*;
use postgres::NoTls;

/// Deterministic 3-day fixture → exactly three day partitions.
const PART_DAYS: [&str; 3] = [
    "created_at=2023-01-01",
    "created_at=2023-01-02",
    "created_at=2023-01-03",
];

struct PgCleanup(String);

impl Drop for PgCleanup {
    fn drop(&mut self) {
        if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, NoTls) {
            let _ = c.execute(&format!("DROP TABLE IF EXISTS {}", self.0), &[]);
        }
    }
}

/// Seed a small `id / title / created_at` table spanning the three PART_DAYS
/// (2 + 2 + 1 rows). Returns the table name and a guard that drops it.
fn seed_partition_source() -> (String, PgCleanup) {
    let table = unique_name("ci_part_src");
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, title TEXT, created_at TIMESTAMP);
         INSERT INTO {table} (id, title, created_at) VALUES
           (1, 'a', '2023-01-01 09:00:00'),
           (2, 'b', '2023-01-01 18:00:00'),
           (3, 'c', '2023-01-02 09:00:00'),
           (4, 'd', '2023-01-02 18:00:00'),
           (5, 'e', '2023-01-03 09:00:00');",
    ))
    .expect("seed partition source table");
    (table.clone(), PgCleanup(table))
}

/// Run a partitioned export of `table` (by `created_at`, day) with `--reconcile`
/// through the destination the `dest` closure attaches. Returns `(success, stderr)`.
fn run_partitioned_reconcile(
    table: &str,
    dest: impl FnOnce(Rig) -> Rig,
    env: &[(&str, &str)],
) -> (bool, String) {
    let export_name = unique_name("ci_part_cloud");
    let rig = dest(
        Rig::pg_batch(&export_name)
            .query(&format!("SELECT id, title, created_at FROM {table}"))
            .export_line("partition_by: created_at")
            .export_line("partition_granularity: day"),
    );
    let out = rig.run_args_env(&["--export", &export_name, "--reconcile"], env);
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
#[ignore = "live: requires docker compose postgres + minio"]
fn partition_to_s3_minio_with_reconcile() {
    require_alive(LiveService::Postgres);
    require_alive(LiveService::Minio);
    let (table, _guard) = seed_partition_source();

    let bucket = "rivet-qa-parity";
    ensure_minio_bucket(bucket);
    let base = unique_name("ci_part_s3");

    let env = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];

    let (ok, stderr) = run_partitioned_reconcile(
        &table,
        |r: Rig| r.dest_s3(bucket, &format!("{base}/{{partition}}"), MINIO_ENDPOINT),
        &env,
    );
    assert!(
        ok,
        "partitioned export → S3 with --reconcile failed (reconcile/validate mismatch?):\n{stderr}"
    );

    let ls = minio_mc(&format!(
        "mc ls --recursive local/{bucket}/{base} 2>/dev/null"
    ))
    .output()
    .expect("mc ls");
    let listing = String::from_utf8_lossy(&ls.stdout);
    for day in PART_DAYS {
        assert!(
            listing.contains(day),
            "S3 bucket missing partition `{day}`;\nmc ls:\n{listing}"
        );
    }
    assert!(
        listing.matches(".parquet").count() >= PART_DAYS.len(),
        "S3 must hold >= {} parquet (one per day partition);\nmc ls:\n{listing}",
        PART_DAYS.len()
    );
}

struct GcsPrefixCleanup {
    bucket: String,
    prefix: String,
}

impl Drop for GcsPrefixCleanup {
    fn drop(&mut self) {
        gcs_delete_prefix(&self.bucket, &self.prefix);
    }
}

/// A partitioned `--reconcile` export to signed real GCS stores `created_at=<day>` names, read back by a GCS list.
#[test]
#[ignore = "live: requires docker compose postgres + the warehouse env (BIGQUERY_TEST_PROJECT, RIVET_TEST_GCS_BUCKET) and a Google credential"]
fn partition_to_gcs_live_with_reconcile() {
    let _pg = needs::<Postgres>();
    let Some((_project, bucket)) = warehouse_or_skip("part_gcs_live") else {
        return;
    };
    let (table, _guard) = seed_partition_source();
    let base = format!("rivet-live/{}", unique_name("ci_part_gcs_live"));
    let _cleanup = GcsPrefixCleanup {
        bucket: bucket.clone(),
        prefix: base.clone(),
    };

    let (ok, stderr) = run_partitioned_reconcile(
        &table,
        |r: Rig| r.dest_gcs_live(&bucket, &format!("{base}/{{partition}}")),
        &[],
    );
    assert!(
        ok,
        "partitioned export → real GCS with --reconcile failed (reconcile/validate mismatch?):\n{stderr}"
    );

    let names = gcs_list(&bucket, &base);
    assert!(
        !names.iter().any(|n| n.contains("%3D")),
        "GCS object names are encoded twice (`created_at%3D...`):\n{names:#?}"
    );
    for day in PART_DAYS {
        assert!(
            names.iter().any(|n| n.contains(&format!("/{day}/"))),
            "GCS prefix missing partition `{day}`;\nobjects:\n{names:#?}"
        );
    }
    assert!(
        names.iter().filter(|n| n.ends_with(".parquet")).count() >= PART_DAYS.len(),
        "GCS must hold >= {} parquet (one per day partition);\nobjects:\n{names:#?}",
        PART_DAYS.len()
    );
    assert!(
        names.iter().any(|n| n.ends_with("/_SUCCESS")),
        "GCS prefix holds no `_SUCCESS` marker;\nobjects:\n{names:#?}"
    );
}

/// A partitioned `--reconcile` export through the anonymous (unsigned) GCS path stores `created_at=<day>` names. Open defect #1388: the upload name is encoded twice, so it lands as `created_at%3D<day>`.
#[test]
#[ignore = "live+gate-only: requires docker compose postgres + fake-gcs; red until #1388"]
fn open_defect_gcs_anonymous_partition_names() {
    require_alive(LiveService::Postgres);
    require_alive(LiveService::FakeGcs);
    let (table, _guard) = seed_partition_source();

    let bucket = "rivet-qa-parity-gcs";
    ensure_gcs_bucket(bucket);
    let base = unique_name("ci_part_gcs");

    let (ok, stderr) = run_partitioned_reconcile(
        &table,
        |r: Rig| r.dest_gcs(bucket, &format!("{base}/{{partition}}"), FAKE_GCS_ENDPOINT),
        &[],
    );
    assert!(
        ok,
        "partitioned export → GCS with --reconcile failed (reconcile/validate mismatch?):\n{stderr}"
    );

    let mut s = TcpStream::connect("127.0.0.1:4443").unwrap();
    let req = format!(
        "GET /storage/v1/b/{bucket}/o?prefix={base} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    assert!(
        !resp.contains("%3D"),
        "GCS object names are double-encoded (`created_at%3D...`);\nlist response:\n{resp}"
    );
    for day in PART_DAYS {
        assert!(
            resp.contains(day),
            "GCS bucket missing partition `{day}`;\nlist response:\n{resp}"
        );
    }
    assert!(
        resp.matches(".parquet").count() >= PART_DAYS.len(),
        "GCS must hold >= {} parquet (one per day partition);\nlist response:\n{resp}",
        PART_DAYS.len()
    );
}
