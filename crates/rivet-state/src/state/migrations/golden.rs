//! The persisted state as bytes: the schema at every ladder version, the rows one store writes for fixed keys, and the lease files it names (ADR-0044 step 2).

use rusqlite::Connection;
use rusqlite::types::ValueRef;

use crate::config::Config;
use crate::state::migrations;
use crate::state::migrations::{MIGRATIONS, PG_MIGRATIONS, ensure_schema_version_table};
use crate::state::{Landing, ProgressKey, StateStore};

/// The text this test compares the bytes with.
const GOLDEN: &str = include_str!("golden.txt");

/// A store's rows hold this in place of a wall-clock time or a host and process.
const VARIES: &str = "<varies>";

/// Every schema object of `conn`, one line each, in name order.
fn schema_of(conn: &Connection) -> Vec<String> {
    let mut stmt = conn
        .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name")
        .unwrap();
    stmt.query_map([], |r| {
        Ok(format!(
            "{} {} on {}: {}",
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<String>>(3)?.unwrap_or_default()
        ))
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

/// The hex xxh3 of `lines` joined by newlines.
fn digest(lines: &[String]) -> String {
    format!(
        "{:016x}",
        xxhash_rust::xxh3::xxh3_64(lines.join("\n").as_bytes())
    )
}

/// One line per ladder version: the digest of the SQLite schema it leaves and of the Postgres text it runs.
fn ladder_lines() -> Vec<String> {
    let conn = Connection::open_in_memory().unwrap();
    ensure_schema_version_table(&conn).unwrap();
    let mut out = Vec::new();
    for ((ver, sql), (pg_ver, pg_sql)) in MIGRATIONS.iter().zip(PG_MIGRATIONS) {
        conn.execute_batch(&format!(
            "BEGIN;\n{sql}\nINSERT INTO schema_version (version) VALUES ({ver});\nCOMMIT;"
        ))
        .unwrap();
        out.push(format!(
            "v{ver} sqlite {} pg v{pg_ver} {}",
            digest(&schema_of(&conn)),
            digest(&[(*pg_sql).to_string()])
        ));
    }
    out
}

/// Every row of every table of `conn`, sorted within its table, a varying value as [`VARIES`].
fn rows_of(conn: &Connection) -> Vec<String> {
    let mut tables = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap();
    let names: Vec<String> = tables
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut out = Vec::new();
    for table in names {
        let mut lines = Vec::new();
        let mut stmt = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
        let columns: Vec<String> = stmt.column_names().map(str::to_string).collect();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let cells: Vec<String> = columns
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let value = match row.get_ref(i).unwrap() {
                        ValueRef::Null => "NULL".to_string(),
                        ValueRef::Integer(n) => n.to_string(),
                        ValueRef::Real(x) => x.to_string(),
                        ValueRef::Text(t) => format!("{:?}", String::from_utf8_lossy(t)),
                        ValueRef::Blob(b) => format!("blob {b:?}"),
                    };
                    let varies = (name.ends_with("_at") || name == "holder") && value != "NULL";
                    format!("{name}={}", if varies { VARIES } else { &value })
                })
                .collect();
            lines.push(format!("{table}: {}", cells.join(" | ")));
        }
        lines.sort();
        out.extend(lines);
    }
    out
}

/// The source and destination state keys of a fixed config, and the rows and lease files a store writes under them.
fn written_lines() -> Vec<String> {
    let cfg = Config::from_yaml(
        r#"
source: { type: postgres, url: "postgresql://u:secret@Db.Host/app?sslmode=require" }
exports:
  - name: orders
    query: "SELECT * FROM public.orders"
    mode: incremental
    cursor_column: updated_at
    format: parquet
    destination: { type: s3, bucket: b, prefix: "runs/{date}/{export}/", region: us-east-1 }
"#,
    )
    .unwrap();
    let source = cfg.source.state_key();
    let destination = cfg.exports[0].destination.state_key();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("rivet_state.db");
    let store = StateStore::open_at_path(&db).unwrap();
    let incremental = ProgressKey {
        export_name: "orders".into(),
        source: source.clone(),
        superseded_source: None,
        stream: "public.orders".into(),
        schema: "public".into(),
        population: String::new(),
        column: Some("updated_at".into()),
        landing: Landing {
            destination: "s3://b/runs/{date}/{export}/".into(),
            format: "parquet".into(),
        },
        mode: "incremental",
        continues_high_water: true,
        resumable: false,
        shape: Default::default(),
    };
    store
        .cursors()
        .update_with_column(&incremental, "2026-12-01 00:00:00")
        .unwrap();
    let chunked = ProgressKey::chunked("events", &source);
    store
        .chunk_runs()
        .open_chunk_run(&chunked, "run-2", "plan-h", 3, &[(0, 99), (100, 199)])
        .unwrap();
    let cdc = ProgressKey::cdc(
        "cdc_all",
        &source,
        &["public.b".to_string(), "public.a".to_string()],
    );
    store.cursors().set_resume_run_id(&cdc, "run-3").unwrap();
    let lease = store
        .leases()
        .try_load_lease("orders@s3://b/runs/{date}:x+y/")
        .unwrap()
        .unwrap();
    let mut files: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".lease-"))
        .collect();
    files.sort();
    drop(lease);
    let conn = Connection::open(&db).unwrap();
    let mut out = vec![
        format!("source key {source:?}"),
        format!("destination key {destination:?}"),
    ];
    out.extend(files.into_iter().map(|f| format!("lease file {f}")));
    out.extend(rows_of(&conn));
    out
}

/// The schema of every ladder version, the last version's schema in full, and the bytes one store writes are the recorded ones.
#[test]
fn the_persisted_state_is_the_recorded_bytes() {
    let last = Connection::open_in_memory().unwrap();
    migrations::migrate(&last).unwrap();
    let actual = [
        vec!["# ladder".to_string()],
        ladder_lines(),
        vec!["# schema".to_string()],
        schema_of(&last),
        vec!["# written".to_string()],
        written_lines(),
    ]
    .concat()
    .join("\n")
        + "\n";
    assert!(
        actual == GOLDEN,
        "the persisted state changed; the bytes now are:\n=====\n{actual}=====",
    );
}
