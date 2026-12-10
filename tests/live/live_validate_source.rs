//! `rivet validate --depth source` reads a delivery back against the source's own counts: a value the source holds that the delivered files do not is verified wrong by code, on each engine.

use crate::common::*;
use crate::live_sabotage::seeded;

const READBACK: &str = "RIVET_VERIFY_SOURCE_READBACK";

fn validate(rig: &Rig, depth: &str) -> (Option<i32>, String) {
    let out = rig.cli(&["validate", "--export", rig.export_name(), "--depth", depth]);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code(), text)
}

/// A delivery that matches the source passes at `source`; once the source holds a value the file lacks, `full` still passes and `source` is exit 3 with the code and the column.
fn a_value_the_files_lack_is_found_in_the_source(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "vsrc");
    let rig = engine.rig(&table);
    rig.run_ok();

    let (code, text) = validate(&rig, "source");
    assert_eq!(
        code,
        Some(0),
        "a delivery equal to its source passes:\n{text}"
    );

    engine.exec(&format!(
        "UPDATE {table} SET label = {} WHERE id = 4",
        engine.text_literal(Some("late"))
    ));

    let (code, text) = validate(&rig, "full");
    assert_eq!(
        code,
        Some(0),
        "full grades the files alone and stays green:\n{text}"
    );

    let (code, text) = validate(&rig, "source");
    assert_eq!(
        code,
        Some(3),
        "the source holds a value the files lack:\n{text}"
    );
    assert!(
        text.contains(&format!("[{READBACK}]")) && text.to_lowercase().contains("column 'label'"),
        "the verdict names its code and the column:\n{text}"
    );
}

/// A row the source gained after the run is a row the files lack.
fn a_row_the_files_lack_is_found_in_the_source(engine: SqlEngine) {
    let (table, _guard) = seeded(engine, "vsrcrow");
    let rig = engine.rig(&table);
    rig.run_ok();
    engine.insert(&table, 100..=100, 1, Some(10));
    let (code, text) = validate(&rig, "source");
    assert_eq!(code, Some(3), "{text}");
    assert!(
        text.contains(&format!("[{READBACK}]")) && text.contains("rows"),
        "{text}"
    );
}

#[test]
#[ignore = "live: postgres"]
fn validate_source_finds_a_value_the_files_lack_postgres() {
    a_value_the_files_lack_is_found_in_the_source(SqlEngine::Pg);
}

#[test]
#[ignore = "live: postgres"]
fn validate_source_finds_a_row_the_files_lack_postgres() {
    a_row_the_files_lack_is_found_in_the_source(SqlEngine::Pg);
}

#[test]
#[ignore = "live: mysql"]
fn validate_source_finds_a_value_the_files_lack_mysql() {
    a_value_the_files_lack_is_found_in_the_source(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: mysql"]
fn validate_source_finds_a_row_the_files_lack_mysql() {
    a_row_the_files_lack_is_found_in_the_source(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: mssql"]
fn validate_source_finds_a_value_the_files_lack_mssql() {
    a_value_the_files_lack_is_found_in_the_source(SqlEngine::Mssql);
}

#[test]
#[ignore = "live: mssql"]
fn validate_source_finds_a_row_the_files_lack_mssql() {
    a_row_the_files_lack_is_found_in_the_source(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn validate_source_finds_a_value_the_files_lack_oracle() {
    a_value_the_files_lack_is_found_in_the_source(SqlEngine::Oracle);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn validate_source_finds_a_row_the_files_lack_oracle() {
    a_row_the_files_lack_is_found_in_the_source(SqlEngine::Oracle);
}

/// A partition_by export emptied at the source is unverified at `source` beside a plain export that is read back.
fn a_partition_export_emptied_at_the_source_is_unverified(engine: SqlEngine) {
    let (emptied, _emptied_guard) = seeded(engine, "vsrcpart");
    let (plain, _plain_guard) = seeded(engine, "vsrcplain");
    engine.exec(&format!("DELETE FROM {emptied}"));
    let dest = tempfile::tempdir().unwrap();
    let column = if engine.folds_upper() {
        "SERVER_TIME"
    } else {
        "server_time"
    };
    let rig = engine
        .rig(&emptied)
        .export_line(&format!("partition_by: {column}"))
        .export_line("partition_granularity: day")
        .dest_path(dest.path().join("{partition}"))
        .also_batch_export("plain", &plain, "full");
    rig.run_ok();

    let out = rig.cli(&["validate", "--depth", "source"]);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "a partition_by export with no partition in the source is unverified:\n{text}"
    );
    assert!(
        text.contains("[RIVET_VALIDATE_UNVERIFIED]")
            && text.contains(&format!("export '{}'", rig.export_name())),
        "the verdict names its code and lists the emptied export:\n{text}"
    );
    assert!(
        !text.contains("export 'plain'"),
        "the plain export is read back and not listed:\n{text}"
    );
}

#[test]
#[ignore = "live: postgres"]
fn validate_source_unverified_partition_export_postgres() {
    a_partition_export_emptied_at_the_source_is_unverified(SqlEngine::Pg);
}

#[test]
#[ignore = "live: mysql"]
fn validate_source_unverified_partition_export_mysql() {
    a_partition_export_emptied_at_the_source_is_unverified(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: mssql"]
fn validate_source_unverified_partition_export_mssql() {
    a_partition_export_emptied_at_the_source_is_unverified(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn validate_source_unverified_partition_export_oracle() {
    a_partition_export_emptied_at_the_source_is_unverified(SqlEngine::Oracle);
}
