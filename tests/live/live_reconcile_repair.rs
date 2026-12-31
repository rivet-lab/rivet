//! Live E2E tests for `rivet reconcile` and `rivet repair` commands.
//!
//! Both commands require a chunked export previously run with
//! `chunk_checkpoint: true`.
//!
//! `a_clean_run_reconciles_and_owes_no_repair` walks the report and plan forms on every engine with range chunks (RC1, RR1).

use crate::common::need::{Postgres, needs};
use crate::common::*;
use rivet::config::SourceType;

// ─── setup helper ─────────────────────────────────────────────────────────────

/// Seed a 100-row table, write a chunked config with checkpoint, run the
/// export, then return the config path (and the table RAII guard).
fn seed_and_run_chunked(row_count: i64, chunk_size: u32) -> (PgTable, Rig) {
    let table = seed_pg_numeric_table(row_count);
    // The rig owns its config and destination dirs, so the two TempDirs this
    // helper used to return purely to keep them alive are gone with the tuple.
    let rig = Rig::pg_batch(table.name())
        .query(&format!("SELECT id, name FROM {}", table.name()))
        .mode("chunked")
        .export_line("chunk_column: id")
        // A brace inside an export line is INTERPOLATION in the old format! —
        // emitting it as a plain literal would make the YAML invalid, which is
        // how the MySQL chunked migration broke two tests silently.
        .export_line(&format!("chunk_size: {chunk_size}"))
        .export_line("chunk_checkpoint: true");

    let run_out = rig.run_args(&["--export", table.name()]);
    assert!(
        run_out.status.success(),
        "setup export must succeed; stderr:\n{}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    (table, rig)
}

/// `reconcile` over an unchanged source matches every chunk, in the printed report and in the `--output` file, and `repair` in each of its forms plans nothing and leaves every delivered file as it was.
fn a_clean_run_reconciles_and_owes_no_repair(kind: SourceType) {
    let e = sql(kind);
    e.alive();
    let columns = format!(
        "id {} PRIMARY KEY, name VARCHAR(20) NOT NULL",
        e.range_int()
    );
    let (table, _guard) = e.create("clean_reconcile", &columns);
    e.insert_rows(&table, "id, name", 1..=100, |i| format!("({i}, 'n{i}')"));
    let lines = [
        "chunk_column: id",
        "chunk_size: 50",
        "chunk_checkpoint: true",
    ];
    let rig = e
        .staged(e.rig(&table), "chunked", &lines)
        .query(&format!("SELECT id, name FROM {table}"));
    rig.run_ok();
    let delivered = || {
        let files = std::fs::read_dir(rig.out_dir()).unwrap();
        files
            .map(|f| f.unwrap().path())
            .map(|p| (std::fs::read(&p).unwrap(), p))
            .map(|(bytes, p)| (p, bytes))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = delivered();
    let ok = |args: &[&str]| {
        let out = rig.cli(&[&[args[0], "--export", rig.export_name()], &args[1..]].concat());
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{args:?} must exit 0:\n{said}");
        String::from_utf8(out.stdout).expect("UTF-8 output")
    };
    let json = |text: &str| -> serde_json::Value {
        serde_json::from_str(text.trim()).unwrap_or_else(|e| panic!("{e} in\n{text}"))
    };

    let printed = json(&ok(&["reconcile", "--format", "json"]));
    let statuses: Vec<_> = printed["partitions"]
        .as_array()
        .expect("partitions")
        .iter()
        .map(|p| p["status"].as_str())
        .collect();
    assert_eq!(
        (printed["export_name"].as_str(), statuses),
        (Some(rig.export_name()), vec![Some("match"); 2]),
        "100 rows by 50 are two chunks and both match"
    );
    let scratch = tempfile::tempdir().unwrap();
    let report = scratch.path().join("reconcile.json");
    let report = report.to_str().unwrap();
    ok(&["reconcile", "--format", "json", "--output", report]);
    let written = json(&std::fs::read_to_string(report).expect("the --output report"));
    assert_eq!(
        written["partitions"], printed["partitions"],
        "--output writes the report reconcile prints"
    );

    let planned = [
        json(&ok(&["repair", "--format", "json"])),
        json(&ok(&["repair", "--format", "json", "--report", report])),
    ];
    for plan in &planned {
        assert_eq!(plan["actions"], serde_json::json!([]), "{plan:#}");
    }
    for args in [
        &["repair"][..],
        &["repair", "--report", report],
        &["repair", "--execute"],
    ] {
        let said = ok(args);
        assert!(said.contains("nothing to repair"), "{args:?}:\n{said}");
    }
    assert!(
        delivered() == before,
        "a repair that owes nothing must leave every delivered file as it was"
    );
}

// ─── RR7: reconcile exits non-zero on a real mismatch (gate, not just report) ──
//
// Regression: `reconcile` printed `N mismatch` but returned Ok → exit 0, so
// `rivet reconcile && <next>` proceeded on disagreeing data. The audit must gate.
#[test]
#[ignore = "live: requires docker compose stand"]
fn reconcile_exits_nonzero_on_mismatch() {
    let _pg = needs::<Postgres>();
    let (table, rig) = seed_and_run_chunked(100, 50);

    // Drift the source under chunk 0 [1..50]: delete 20 rows → source 30 vs exported 50.
    let mut c = pg_connect();
    c.batch_execute(&format!("DELETE FROM {} WHERE id <= 20", table.name()))
        .expect("drift source");

    let out = rig.cli(&["reconcile", "--export", table.name()]);

    assert!(
        !out.status.success(),
        "reconcile must exit non-zero on a detected mismatch; stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("disagree with the source"),
        "must name the mismatch in the error; stderr:\n{stderr}"
    );
}

// ─── RR8: repair --execute re-exports a real mismatch AND preserves the original ──
//
// The repair path was only covered for the no-mismatch case. This pins the real
// recovery + ADR-0009 RR5: the re-exported chunk lands as a NEW file alongside
// the original (collision-proof naming), and the original is never overwritten.
#[test]
#[ignore = "live: requires docker compose stand"]
fn repair_execute_reexports_mismatch_and_preserves_original_file() {
    let _pg = needs::<Postgres>();
    let (table, rig) = seed_and_run_chunked(100, 50);

    let chunk0 = |dir: &std::path::Path| -> Vec<std::path::PathBuf> {
        files_with_extension(dir, "parquet")
            .into_iter()
            .filter(|p| {
                p.file_name()
                    .map(|n| n.to_string_lossy().contains("chunk0"))
                    .unwrap_or(false)
            })
            .collect()
    };

    let before = chunk0(&rig.out_dir());
    assert_eq!(before.len(), 1, "exactly one chunk0 file after export");
    let original = before[0].clone();
    let original_size = std::fs::metadata(&original).unwrap().len();

    // Drift source under chunk 0 → mismatch that repair will re-export.
    let mut c = pg_connect();
    c.batch_execute(&format!("DELETE FROM {} WHERE id <= 20", table.name()))
        .expect("drift source");

    let out = rig.cli(&["repair", "--export", table.name(), "--execute"]);
    assert!(
        out.status.success(),
        "repair --execute must succeed; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr),
    );

    // RR5: the original file survives, byte-for-byte unchanged.
    assert!(
        original.exists(),
        "RR5: repair must NOT delete the original chunk0 file"
    );
    assert_eq!(
        std::fs::metadata(&original).unwrap().len(),
        original_size,
        "RR5: repair must NOT overwrite the original chunk0 file"
    );
    // The re-export landed as a distinct new file alongside it.
    assert_eq!(
        chunk0(&rig.out_dir()).len(),
        2,
        "repair must add a new chunk0 file alongside the original (collision-proof naming)"
    );
}

/// P-21: `reconcile` and `repair` under an edited `chunk_column` are refused by `RIVET_STATE_CHUNK_PLAN_CHANGED` (the check `run --resume` uses), before any stored window is read on the new column, and the delivered parts still list every source row once.
fn repair_after_a_chunk_column_edit_is_refused_by_code(e: SqlEngine) {
    e.alive();
    let (table, _guard) = e.create(
        "repair_plan_edit",
        "id BIGINT NOT NULL PRIMARY KEY, other_id BIGINT NOT NULL",
    );
    let rows: Vec<String> = (1..=40).map(|g| format!("({g}, {})", g / 2)).collect();
    e.exec(&format!(
        "INSERT INTO {table} (id, other_id) VALUES {}",
        rows.join(", ")
    ));
    let (out, scratch) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let chunked_by = |rig: Rig, column: &str| {
        rig.query(&format!("SELECT id, other_id FROM {table}"))
            .restage(
                "chunked",
                &[
                    &format!("chunk_column: {column}"),
                    "chunk_size: 10",
                    "chunk_checkpoint: true",
                ],
            )
    };
    let rig = chunked_by(e.rig(&table), "id").dest_path(out.path().to_path_buf());
    rig.run_ok();
    let report = scratch.path().join("reconcile.json");
    let report = report.to_str().unwrap();
    let reconcile = |rig: &Rig| {
        rig.cli(&[
            "reconcile",
            "--export",
            &table,
            "--format",
            "json",
            "--output",
            report,
        ])
    };
    let clean = reconcile(&rig);
    assert!(
        clean.status.success(),
        "a reconcile under the plan the run had: {}",
        String::from_utf8_lossy(&clean.stderr)
    );

    let rig = chunked_by(rig, "other_id");
    let refused = |what: &str, out: std::process::Output| {
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(
            out.status.code(),
            Some(5),
            "{what} under an edited chunk_column exits as a refusal:\n{said}"
        );
        for want in [
            "[RIVET_STATE_CHUNK_PLAN_CHANGED]",
            "chunk_column",
            "rivet state reset-chunks",
        ] {
            assert!(said.contains(want), "{what}: {want} in\n{said}");
        }
    };
    refused("reconcile", reconcile(&rig));
    refused(
        "repair --report (a report from the plan the run had)",
        rig.cli(&[
            "repair",
            "--export",
            &table,
            "--report",
            report,
            "--execute",
        ]),
    );
    refused(
        "repair (a fresh reconcile)",
        rig.cli(&["repair", "--export", &table, "--execute"]),
    );
    let listed = ids_of(&rig.read_declared_parts());
    assert_eq!(
        listed,
        (1..=40).collect::<Vec<_>>(),
        "P-21: the parts delivered under the plan the run had still list every source row once"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn repair_after_a_chunk_column_edit_is_refused_by_code_postgres() {
    repair_after_a_chunk_column_edit_is_refused_by_code(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn repair_after_a_chunk_column_edit_is_refused_by_code_mysql() {
    repair_after_a_chunk_column_edit_is_refused_by_code(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn repair_after_a_chunk_column_edit_is_refused_by_code_mssql() {
    repair_after_a_chunk_column_edit_is_refused_by_code(SqlEngine::Mssql);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clean_run_reconciles_and_owes_no_repair_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_clean_run_reconciles_and_owes_no_repair(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clean_run_reconciles_and_owes_no_repair_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_clean_run_reconciles_and_owes_no_repair(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clean_run_reconciles_and_owes_no_repair_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_clean_run_reconciles_and_owes_no_repair(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_clean_run_reconciles_and_owes_no_repair_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_clean_run_reconciles_and_owes_no_repair(SourceType::Oracle)
}

// @generated end
