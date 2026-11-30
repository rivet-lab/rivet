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
    let label = engine.col("label");

    let (code, text) = validate(&rig, "source");
    assert_eq!(
        code,
        Some(0),
        "a delivery equal to its source passes:\n{text}"
    );

    engine.exec(&format!(
        "UPDATE {table} SET {label} = {} WHERE id = 4",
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
