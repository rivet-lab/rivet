//! Full export, a run killed after it published new parts, `run --resume`, then `rivet load` into ClickHouse: the warehouse holds the last successful run's rows once (docs/guarantee-matrix.yaml, load takes only the parts `Success` manifests list).

use crate::common::*;
use mysql::prelude::Queryable;

/// Rows at the source.
pub(super) const ROWS: i64 = 20_000;

/// Which `load:` options the cell runs with.
#[derive(Clone, Copy, Debug)]
enum Load {
    Default,
    GcOrphans,
    CleanupSource,
}

impl Load {
    /// The options this variant adds to the `load:` block.
    fn options(self) -> &'static str {
        match self {
            Load::Default => "",
            Load::GcOrphans => ", gc_orphans: true",
            Load::CleanupSource => ", cleanup_source: true",
        }
    }
}

/// A seeded source table and the guard that drops it.
pub(super) type Seeded = (String, Box<dyn std::any::Any>);

/// `(id, v = id * 10, p)` for ids `1..=ROWS` on Postgres, `p` poorly compressible text.
pub(super) fn seed_postgres() -> Seeded {
    let name = unique_name("rtl");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, p TEXT NOT NULL);
             INSERT INTO {name} SELECT g, g * 10, md5(g::text) || md5((g * 7)::text) || md5((g * 13)::text)
               FROM generate_series(1, {ROWS}) g;"
        ))
        .expect("seed postgres");
    (name.clone(), Box::new(PgTable::adopt(name)))
}

/// The same table on MySQL.
pub(super) fn seed_mysql() -> Seeded {
    let name = unique_name("rtl");
    let mut c = mysql_connect();
    c.query_drop(format!(
        "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, p VARCHAR(100) NOT NULL)"
    ))
    .expect("create mysql table");
    c.query_drop("SET SESSION cte_max_recursion_depth = 100000")
        .expect("raise the recursion depth");
    c.query_drop(format!(
        "INSERT INTO {name} WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {ROWS})
         SELECT n, n * 10, CONCAT(MD5(n), MD5(n * 7), MD5(n * 13)) FROM s"
    ))
    .expect("seed mysql");
    (name.clone(), Box::new(MysqlTable::adopt(name)))
}

/// The `.parquet` objects under the rig's fake-gcs destination.
pub(super) fn parquet_objects(rig: &Rig) -> Vec<String> {
    let (bucket, prefix) = rig.fake_gcs_destination();
    fake_gcs_names(&bucket, &prefix)
        .into_iter()
        .filter(|n| n.ends_with(".parquet"))
        .collect()
}

/// One cycle of `seed`'s table through `e`: full run, killed run, `--resume`, load; the warehouse must hold the source once.
fn resume_then_load(e: SqlEngine, seed: fn() -> Seeded, load: Load) {
    e.alive();
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "rtl") else {
        return;
    };
    let (table, _guard) = seed();
    w.adopt(&table);
    let mut rig = w.shape(
        e.rig(&table)
            .export_line("max_file_size: 128KB")
            .export_line("tuning: {batch_size: 500, throttle_ms: 150}"),
        "id",
    );
    w.add_clickhouse_load_options(&mut rig, "id", load.options());

    rig.run_ok();
    let complete = parquet_objects(&rig);
    assert!(
        complete.len() >= 6,
        "the cell needs a many-part export: {complete:?}"
    );
    let killed = rig.killed_after_new_parts(&complete, 2);
    assert!(killed.len() >= 2, "the killed run left no new part");
    let resumed = rig.run_args(&["--resume"]);
    assert!(
        resumed.status.success(),
        "run --resume must exit 0:\n{}",
        String::from_utf8_lossy(&resumed.stderr)
    );

    let (bucket, prefix) = rig.fake_gcs_destination();
    let pulled = tempfile::tempdir().expect("tempdir");
    gcs_pull_prefix(FAKE_GCS_ENDPOINT, &bucket, &prefix, None, pulled.path());
    let key = "id";
    let source: Vec<(i64, i64)> = (1..=ROWS).map(|i| (i, i * 10)).collect();
    let newest = Warehouse::declared_pairs(pulled.path(), key, "v", true);
    assert_eq!(
        newest, source,
        "the newest run's manifest must name the source"
    );
    let standing = Warehouse::declared_pairs(pulled.path(), key, "v", false);
    assert!(
        standing.len() > source.len(),
        "the cell needs a prefix holding more rows than the source ({} declared); a load by listing would show it",
        standing.len()
    );

    for step in ["first load", "second load"] {
        let said = w.load(&rig);
        assert!(
            said.contains("LOAD OK") || step == "second load",
            "{load:?} {step}:\n{said}"
        );
        let got = w.pairs(&rig, &table, key, "v", false, false);
        let distinct: std::collections::BTreeSet<i64> = got.iter().map(|p| p.0).collect();
        assert_eq!(
            (got.len(), distinct.len()),
            (source.len(), source.len()),
            "{load:?} {step}: ClickHouse count and uniqExact(id) must equal the source's"
        );
        assert_eq!(
            got, source,
            "{load:?} {step}: ClickHouse holds the source's rows"
        );
    }
    rig.empty_fake_gcs_destination();
}

#[test]
#[ignore = "live: requires docker compose postgres clickhouse fake-gcs"]
fn resume_then_load_holds_the_source_once_postgres() {
    resume_then_load(SqlEngine::Pg, seed_postgres, Load::Default);
}

#[test]
#[ignore = "live: requires docker compose postgres clickhouse fake-gcs"]
fn resume_then_load_with_gc_orphans_holds_the_source_once_postgres() {
    resume_then_load(SqlEngine::Pg, seed_postgres, Load::GcOrphans);
}

#[test]
#[ignore = "live: requires docker compose postgres clickhouse fake-gcs"]
fn resume_then_load_with_cleanup_source_holds_the_source_once_postgres() {
    resume_then_load(SqlEngine::Pg, seed_postgres, Load::CleanupSource);
}

#[test]
#[ignore = "live: requires docker compose mysql clickhouse fake-gcs"]
fn resume_then_load_holds_the_source_once_mysql() {
    resume_then_load(SqlEngine::Mysql, seed_mysql, Load::Default);
}

#[test]
#[ignore = "live: requires docker compose mysql clickhouse fake-gcs"]
fn resume_then_load_with_gc_orphans_holds_the_source_once_mysql() {
    resume_then_load(SqlEngine::Mysql, seed_mysql, Load::GcOrphans);
}

#[test]
#[ignore = "live: requires docker compose mysql clickhouse fake-gcs"]
fn resume_then_load_with_cleanup_source_holds_the_source_once_mysql() {
    resume_then_load(SqlEngine::Mysql, seed_mysql, Load::CleanupSource);
}
