//! `batch_size_memory_mb`: a run over more rows than the probe logs the one `memory cap:` line of its engine, measured over the probe's rows (ADR-0042 D6).

use crate::common::need::*;
use crate::common::*;

const PROBE_ROWS: usize = 500;

/// Run `rig` with `batch_size_memory_mb: 1` at info level and return the `memory cap:` line of the run.
fn memory_cap_line(rig: Rig, export: &str) -> String {
    let rig = rig
        .mode("full")
        .export_line("tuning:")
        .export_line("  batch_size_memory_mb: 1");
    let out = rig.run_args_env(&["--export", export], &[("RUST_LOG", "info")]);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "a run under batch_size_memory_mb must succeed; stderr:\n{stderr}"
    );
    let lines: Vec<&str> = stderr
        .lines()
        .filter(|l| l.contains("memory cap: "))
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "the cap rule runs once per export and logs one line; stderr:\n{stderr}"
    );
    lines[0].to_string()
}

fn assert_cap_line(line: &str, engine: &str, probe_rows: Option<usize>) {
    let head = format!("memory cap: {engine}: first batch ");
    assert!(line.contains(&head), "line must name {engine}: {line}");
    if let Some(rows) = probe_rows {
        let over = format!(" over {rows} row(s) = ");
        assert!(
            line.contains(&over),
            "the first batch holds the probe's {rows} rows: {line}"
        );
    }
    assert!(
        line.contains("budget 1 MB") && line.contains("batch_size → "),
        "line must carry the operator's budget and the batch size it gave: {line}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_postgres() {
    let _pg = needs::<Postgres>();
    let table = seed_pg_numeric_table(1200);
    let export = unique_name("bmp_cap_pg");
    let rig = Rig::pg_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "postgres", Some(PROBE_ROWS));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_mysql() {
    let _mysql = needs::<Mysql>();
    let table = seed_mysql_numeric_table(1200);
    let export = unique_name("bmp_cap_my");
    let rig = Rig::mysql_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "mysql", Some(PROBE_ROWS));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_over_the_probe_rows_mssql() {
    let _mssql = needs::<Mssql>();
    let table = seed_mssql_numeric_table(1200);
    let export = unique_name("bmp_cap_ms");
    let rig = Rig::mssql_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "mssql", Some(PROBE_ROWS));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_memory_budget_logs_the_cap_line_oracle() {
    let _oracle = needs::<Oracle>();
    let table = seed_oracle_numeric_table(1200);
    let export = unique_name("bmp_cap_or");
    let rig = Rig::oracle_batch(&export).query(&format!("SELECT id, name FROM {}", table.name()));
    assert_cap_line(&memory_cap_line(rig, &export), "oracle", None);
}
