//! Type matrix to CSV: the serialization contract of each engine (live).

use crate::common::need::{Mysql, Postgres, needs};
use crate::common::*;

use crate::helpers::{
    MATRIX_COLUMN_OVERRIDES_YAML, MysqlCleanup, PgCleanup, setup_mysql_matrix_table,
    setup_pg_matrix_table,
};

/// The text of the one CSV part a full export of `query` over `e` writes.
fn csv_of(e: SqlEngine, query: &str, overrides_yaml: &str) -> String {
    let out_dir = tempfile::tempdir().unwrap();
    let cfg_dir = tempfile::tempdir().unwrap();
    let export_name = unique_name("type_rt_csv_run");
    let yaml = format!(
        r#"
source:
  type: {source}
  url: "{url}"
exports:
  - name: {export_name}
    query: "{query}"
    mode: full
    format: csv
{overrides_yaml}
    destination:
      type: local
      path: {out_dir}
"#,
        source = e.source_type().label(),
        url = e.url(),
        out_dir = out_dir.path().display()
    );
    let cfg_path = write_config(&cfg_dir, &yaml);
    let out = run_rivet_export(&cfg_path, &export_name);
    assert!(
        out.status.success(),
        "{e:?} csv export: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let files = files_with_extension(out_dir.path(), "csv");
    assert_eq!(files.len(), 1, "single csv part");
    std::fs::read_to_string(&files[0]).unwrap()
}

/// A CSV of four matrix rows under a header keeps each decimal as exact text at its scale, never in exponent form.
fn decimals_are_text_at_their_scale(content: &str) {
    assert_eq!(content.lines().count(), 5, "header + 4 rows");
    for exact in ["0.10", "1234.56", "999999999999.99"] {
        assert!(content.contains(exact), "{exact} is not in: {content}");
    }
    assert!(!content.contains("e+"), "{content}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_type_matrix_csv_decimal_and_row_count() {
    let _pg = needs::<Postgres>();
    let table = unique_name("type_rt_pg_csv");
    let enum_type = setup_pg_matrix_table(&table);
    let _guard = PgCleanup {
        table: table.clone(),
        enum_type,
    };
    decimals_are_text_at_their_scale(&csv_of(
        SqlEngine::Pg,
        &format!("SELECT id, amount, fee, price, label FROM {table} ORDER BY id"),
        MATRIX_COLUMN_OVERRIDES_YAML,
    ));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_type_matrix_csv_unicode_and_newlines_escaped() {
    let _pg = needs::<Postgres>();
    let table = unique_name("type_rt_pg_csv_esc");
    let enum_type = setup_pg_matrix_table(&table);
    let _guard = PgCleanup {
        table: table.clone(),
        enum_type,
    };
    let content = csv_of(
        SqlEngine::Pg,
        &format!(
            "SELECT id, note_nullable, large_text FROM {table} WHERE id IN (1, 4) ORDER BY id"
        ),
        "",
    );
    let mut reader = csv::Reader::from_reader(content.as_bytes());
    let rows: Vec<csv::StringRecord> = reader.records().map(|r| r.unwrap()).collect();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].get(1).unwrap().contains('\n'));
    assert!(rows[1].get(1).unwrap().contains("日本語"));
    assert!(rows[0].get(2).unwrap().len() >= 5000);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn mysql_type_matrix_csv_decimal_text_preserved() {
    let _mysql = needs::<Mysql>();
    let table = unique_name("type_rt_my_csv");
    setup_mysql_matrix_table(&table);
    let _guard = MysqlCleanup(table.clone());
    let content = csv_of(
        SqlEngine::Mysql,
        &format!("SELECT id, amount, fee, price, c_int_u FROM {table} ORDER BY id"),
        MATRIX_COLUMN_OVERRIDES_YAML,
    );
    decimals_are_text_at_their_scale(&content);
    assert!(content.contains("4294967295"), "{content}");
}
