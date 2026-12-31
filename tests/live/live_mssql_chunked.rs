//! Live regressions: SQL Server keyset admission of `chunk_by_key` on unique indexes.

use crate::common::need::{Mssql, needs};
use crate::common::*;

/// Epic 18 A2: keyset (seek) pagination on a **non-PK** single-column unique
/// NOT NULL index — parity with Postgres/MySQL, which already discover every
/// such index. Before A2 the MSSQL introspector only treated the single-column
/// PK as a keyset key, so `chunk_by_key: <unique non-PK col>` bailed with
/// "not a usable keyset key"; now it runs via keyset.
#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_keyset_on_non_pk_unique_index() {
    let _mssql = needs::<Mssql>();

    let guard = MssqlTable::adopt(unique_name("a2_keyset_unique"));
    let table = guard.name();
    mssql_exec(&format!(
        "CREATE TABLE {table} (\
           id INT NOT NULL PRIMARY KEY, \
           email NVARCHAR(200) NOT NULL UNIQUE, \
           payload NVARCHAR(100) NULL)",
    ));
    mssql_exec(&format!(
        "INSERT INTO {table} VALUES \
           (1,N'a@x.com',N'p1'),(2,N'b@x.com',N'p2'),(3,N'c@x.com',N'p3'),\
           (4,N'd@x.com',N'p4'),(5,N'e@x.com',N'p5'),(6,N'f@x.com',N'p6')",
    ));

    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_dir = tmp.path().join("out");
    let rig = Rig::mssql_batch(table)
        .mode("chunked")
        .export_line("chunk_by_key: email")
        .export_line("chunk_size: 2")
        .dest_path(out_dir.clone());

    let out = rig.run_args(&[]);

    assert!(
        out.status.success(),
        "keyset on a non-PK unique index must be accepted (A2):\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    // 6 rows / page size 2 ⇒ 3 keyset pages = 3 part files; proves it paged by
    // `email` (the unique non-PK key), not a single full scan or a bail.
    let pq: Vec<_> = std::fs::read_dir(&out_dir)
        .expect("read out_dir")
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    assert_eq!(pq.len(), 3, "expected 3 keyset pages (6 rows / size 2)");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn roast_mssql_chunk_by_key_on_a_nullable_unique_key_bails_loud() {
    let _mssql = needs::<Mssql>();
    let guard = MssqlTable::adopt(unique_name("a2_keyset_nullable"));
    let table = guard.name();
    mssql_exec(&format!(
        "CREATE TABLE {table} (\
           id INT NOT NULL PRIMARY KEY, \
           email NVARCHAR(200) NULL UNIQUE)",
    ));
    // One NULL row (id 2) — the row a mutant-accepted keyset would silently lose.
    mssql_exec(&format!(
        "INSERT INTO {table} VALUES (1,N'a@x.com'),(2,NULL),(3,N'c@x.com')"
    ));
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let rig = Rig::mssql_batch(table)
        .mode("chunked")
        .export_line("chunk_by_key: email")
        .export_line("chunk_size: 2")
        .dest_path(out);
    let err = rig.run_expect_fail();
    assert!(
        err.contains("not a usable keyset key") && err.contains("NOT NULL"),
        "chunk_by_key on a nullable UNIQUE column must bail loud (keyset would silently drop the \
         NULL rows) — got:\n{err}"
    );
}
