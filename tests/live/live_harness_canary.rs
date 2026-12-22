//! Canary tests for the live-infrastructure harness.
//!
//! These tests verify that the shared helpers in `tests/common/mod.rs` reach
//! each docker-compose service correctly.  If any canary fails, nothing else
//! in the live-test matrix can be trusted.
//!
//! Run with:
//!
//! ```text
//! docker compose up -d
//! cargo test --test live_suite -- --ignored
//! ```
//!
//! Every test is `#[ignore = "live: ..."]` so the default offline `cargo test`
//! skips them.

use crate::common::need::{DuckDb, FakeGcs, Minio, Mysql, Postgres, Toxiproxy, needs};
use crate::common::*;
use postgres::NoTls;

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_primary_is_reachable() {
    let _pg = needs::<Postgres>();
    let mut c = pg_connect();
    let rows = c.query("SELECT 1::int AS v", &[]).unwrap();
    let v: i32 = rows[0].get("v");
    assert_eq!(v, 1);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_via_toxiproxy_is_reachable_after_proxy_registration() {
    let _g = toxiproxy_guard();
    let (pg, toxi) = needs::<(Postgres, Toxiproxy)>();
    let front = ensure_toxi_front(&toxi, &pg);

    let mut c = postgres::Client::connect(front.url(), NoTls).expect("pg via toxi");
    let rows = c.query("SELECT 1::int AS v", &[]).unwrap();
    let v: i32 = rows[0].get("v");
    assert_eq!(v, 1);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_via_toxiproxy_is_reachable_after_proxy_registration() {
    let _g = toxiproxy_guard();
    let (mysql, toxi) = needs::<(Mysql, Toxiproxy)>();
    let front = ensure_toxi_front(&toxi, &mysql);

    use mysql::prelude::Queryable;
    let pool = mysql::Pool::new(front.url()).expect("mysql pool via toxi");
    let mut c = pool.get_conn().expect("mysql via toxi");
    let v: Option<i64> = c.query_first("SELECT 1").unwrap();
    assert_eq!(v, Some(1));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_primary_is_reachable() {
    use mysql::prelude::Queryable;
    let _mysql = needs::<Mysql>();
    let mut c = mysql_connect();
    let v: Option<i64> = c.query_first("SELECT 1").unwrap();
    assert_eq!(v, Some(1));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn minio_endpoint_responds_to_health_probe() {
    let _minio = needs::<Minio>();
    // MinIO's live endpoint returns 200 for an anonymous GET; we only assert
    // the TCP-level reachability + that the HTTP response line looks valid.
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let mut s = TcpStream::connect("127.0.0.1:9000").expect("connect minio");
    s.write_all(b"GET /minio/health/live HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    assert!(
        resp.starts_with("HTTP/1."),
        "expected HTTP response from MinIO health, got:\n{resp}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn fake_gcs_endpoint_responds_to_probe() {
    let _gcs = needs::<FakeGcs>();
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let mut s = TcpStream::connect("127.0.0.1:4443").expect("connect fake-gcs");
    s.write_all(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    assert!(
        resp.starts_with("HTTP/1."),
        "expected HTTP response from fake-gcs, got:\n{resp}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn toxiproxy_api_responds_with_json_version() {
    let toxi = needs::<Toxiproxy>();
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let mut s = TcpStream::connect(toxi.addr()).expect("connect toxiproxy");
    s.write_all(b"GET /version HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    assert!(
        resp.starts_with("HTTP/1."),
        "expected HTTP response from toxiproxy, got:\n{resp}"
    );
}

// ─── Harness-level sanity checks ─────────────────────────────

#[test]
#[ignore = "live: requires docker compose postgres"]
fn unique_name_is_collision_free_across_repeated_calls() {
    let names: Vec<String> = (0..1000).map(|_| unique_name("t")).collect();
    let mut sorted = names.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        names.len(),
        sorted.len(),
        "unique_name produced a collision"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_table_guard_seeds_and_drops_table_cleanly() {
    let _pg = needs::<Postgres>();

    let name = {
        let t = seed_pg_numeric_table(10);
        let mut c = pg_connect();
        let rows = c
            .query(&format!("SELECT COUNT(*)::int AS n FROM {}", t.name()), &[])
            .unwrap();
        let n: i32 = rows[0].get("n");
        assert_eq!(n, 10);
        t.name().to_string()
    };
    // After `t` drops, the table must be gone.
    let mut c = pg_connect();
    let rows = c
        .query(
            "SELECT COUNT(*)::int AS n FROM pg_tables WHERE tablename = $1",
            &[&name],
        )
        .unwrap();
    let n: i32 = rows[0].get("n");
    assert_eq!(n, 0, "PgTable guard must DROP the table on scope exit");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_table_guard_seeds_and_drops_table_cleanly() {
    use mysql::prelude::Queryable;
    let _mysql = needs::<Mysql>();

    let name = {
        let t = seed_mysql_numeric_table(5);
        let mut c = mysql_connect();
        let n: Option<i64> = c
            .query_first(format!("SELECT COUNT(*) FROM {}", t.name()))
            .unwrap();
        assert_eq!(n, Some(5));
        t.name().to_string()
    };
    let mut c = mysql_connect();
    let n: Option<i64> = c
        .query_first(format!(
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_schema = DATABASE() AND table_name = '{name}'"
        ))
        .unwrap();
    assert_eq!(
        n,
        Some(0),
        "MysqlTable guard must DROP the table on scope exit"
    );
}

#[test]
#[ignore = "live: requires rivet binary built"]
fn rivet_binary_reachable_via_env_constant() {
    // `run_rivet` uses CARGO_BIN_EXE_rivet which is auto-populated by cargo
    // when running integration tests.  A quick `rivet --version` proves the
    // constant points at the right file and the binary runs.
    let out = run_rivet(&["--version"]);
    assert!(
        out.status.success(),
        "rivet --version should succeed; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.to_lowercase().contains("rivet") || stdout.contains('.'),
        "rivet --version produced unexpected output: {stdout}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_dir_restaged_under_one_label_never_reuses_a_container_path() {
    let _duckdb = needs::<DuckDb>();
    let src = tempfile::tempdir().unwrap();
    let names = ["part#0_chunk0.csv", "part#1_chunk0.csv"];
    let mut seen: Vec<String> = Vec::new();
    for round in 1..=5usize {
        for name in names {
            let body = format!("id\n{}", "0123456789\n".repeat(round * 40));
            std::fs::write(src.path().join(name), body).unwrap();
        }
        let container = stage_for_duckdb(src.path());
        assert!(
            !seen.contains(&container),
            "round {round}: container path {container} was handed out before; its names are cached by the container"
        );
        for name in names {
            let read = std::process::Command::new("docker")
                .args([
                    "exec",
                    DUCKDB_CONTAINER,
                    "cat",
                    &format!("{container}/{name}"),
                ])
                .output()
                .expect("spawn docker exec cat");
            assert_eq!(
                read.stdout,
                std::fs::read(src.path().join(name)).unwrap(),
                "round {round}: {name} must read whole inside the container: {}",
                String::from_utf8_lossy(&read.stderr)
            );
        }
        seen.push(container);
    }
}
