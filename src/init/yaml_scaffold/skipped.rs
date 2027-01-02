//! A table left out of the config, and the line that says why.

use crate::config::SourceType;
use crate::init::TableInfo;
use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
use crate::init::yaml_scaffold::yaml_text::yaml_quote_if_needed;

/// The `# SKIPPED` comment for `table`, recording the table and its reason in `d`.
pub(super) fn skip_line(
    d: &mut ScaffoldDecisions,
    kind: &str,
    table: &str,
    reason: &str,
) -> String {
    let name = yaml_quote_if_needed(table);
    d.skipped.push(table.to_string());
    d.skip_reasons.push(format!("{kind}{name}: {reason}"));
    format!("  # SKIPPED {kind}{name}: {reason}")
}

/// The `# SKIPPED` comment for a table whose name cannot be a `table:` shortcut, naming the gate and the way out.
pub(super) fn skip_ungated_name(
    d: &mut ScaffoldDecisions,
    info: &TableInfo,
    source_type: SourceType,
) -> String {
    if crate::engines::of(source_type).init().table_only {
        return skip_line(
            d,
            "collection ",
            &info.table,
            "its name cannot pass the `table:` identifier gate (letters/digits/_ segments, at \
             most one dot), and `table:` is the only export form MongoDB supports — rename the \
             collection or export it with another tool.",
        );
    }
    skip_line(
        d,
        "",
        &info.table,
        "its name cannot pass the `table:` identifier gate (letters/digits/_ segments, at most \
         one dot), and a CDC export reads its baseline through `table:` — rename the table, or \
         export it with `query:` in a batch mode.",
    )
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::config::dial::DialPosture;
    use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
    use crate::init::yaml_scaffold::skipped::skip_ungated_name;
    use crate::init::yaml_scaffold::test_support::{col, make_table};
    use crate::init::yaml_scaffold::{
        Scaffold, generate_schema_config, scaffold_schema, scaffold_table,
    };
    use crate::init::{ColumnInfo, InitYamlDestination, TableInfo};

    /// A CDC scaffold that leaves out every table it was given, one table or a schema, is refused by code naming each table and its reason.
    #[test]
    fn a_cdc_scaffold_that_leaves_out_every_table_is_refused_by_code() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let unmineable = |name: &str, why: &str| {
            let mut t = make_table(vec![col("ID", "bigint")]);
            t.table = name.into();
            t.cdc_unmineable = Some(format!(
                "oracle cdc: `APP.{name}` cannot be captured: {why}"
            ));
            t
        };
        let blob = unmineable("DOCS", "B BLOB");
        let long = unmineable("A_NAME_LONGER_THAN_LOGMINER_READS", "over 30 bytes");
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let refused = |s: &Scaffold, tables: usize| {
            crate::init::refuse_nothing_exportable(&s.decisions, tables).err()
        };
        let schema = |infos: &[TableInfo]| {
            scaffold_schema(
                infos,
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                "schema APP",
                &InitYamlDestination::default(),
                Some("cdc"),
                DialPosture::Undeclared,
            )
            .unwrap()
        };
        let one = scaffold_table(
            &blob,
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        let err = refused(&one, 1).expect("a lone unmineable table is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        assert!(format!("{err:#}").contains("DOCS: oracle cdc:"), "{err:#}");
        let all = schema(&[blob.clone(), long.clone()]);
        let err = refused(&all, 2).expect("a schema of unmineable tables is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        for why in ["B BLOB", "over 30 bytes"] {
            assert!(format!("{err:#}").contains(why), "{err:#}");
        }
        let huge = unmineable(&"X".repeat(100), "name over 30 bytes");
        let err = refused(&schema(&[huge.clone(), blob.clone()]), 2).expect("refused");
        let text = format!("{err:#}");
        let reasons: Vec<&str> = text.lines().skip(1).collect();
        assert_eq!(reasons.len(), 2, "{text}");
        assert!(
            reasons[0].starts_with(&format!("  {}: oracle cdc:", huge.table)),
            "{text}"
        );
        assert!(reasons[1].starts_with("  DOCS: oracle cdc:"), "{text}");
        assert!(refused(&schema(&[blob, long, plain]), 3).is_none());
        let mut coll = make_table(vec![col("_id", "text")]);
        coll.table = "my-coll".into();
        let mongo = scaffold_table(
            &coll,
            crate::init::source_type_of("mongodb://u@localhost/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            &InitYamlDestination::default(),
            None,
            DialPosture::Undeclared,
        )
        .unwrap();
        let err = refused(&mongo, 1).expect("a lone collection the gate refuses is refused");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
        assert!(
            format!("{err:#}").contains("`table:` identifier gate"),
            "{err:#}"
        );
    }

    /// A CDC scaffold leaves out a table whose name fails the `table:` gate on every engine, names the gate, and is refused when that leaves nothing.
    #[test]
    fn a_cdc_scaffold_leaves_out_a_name_the_table_gate_refuses_on_every_engine() {
        let engines = [
            ("postgresql://u@h/db", "orders"),
            ("mysql://u@h/db", "orders"),
            ("sqlserver://u@h/db", "orders"),
            ("mongodb://u@h/db", "orders"),
            ("oracle://u@h:1521/F", "ORDERS"),
        ];
        let table = |schema: &str, name: &str| {
            let mut t = make_table(vec![col("id", "bigint")]);
            t.schema = schema.into();
            t.table = name.into();
            t
        };
        let one = |url: &str, t: &TableInfo, mode: Option<&str>| {
            scaffold_table(
                t,
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                &InitYamlDestination::default(),
                mode,
                DialPosture::Undeclared,
            )
            .unwrap()
        };
        for (url, good) in engines {
            for bad in ["my-coll", "My Table", "1tbl", "a b"] {
                let cdc = one(url, &table("public", bad), Some("cdc"));
                assert_eq!(cdc.decisions.skipped, [bad], "{url}: {}", cdc.text);
                assert!(
                    cdc.text.contains(&format!("{bad}: its name cannot pass")),
                    "{url}: {}",
                    cdc.text
                );
                assert!(
                    cdc.decisions.skip_reasons[0].contains("`table:` identifier gate"),
                    "{url}: {:?}",
                    cdc.decisions.skip_reasons
                );
                assert!(!cdc.text.contains("mode: cdc"), "{url}: {}", cdc.text);
                let err = crate::init::refuse_nothing_exportable(&cdc.decisions, 1)
                    .expect_err("a lone refused name leaves nothing");
                crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
                assert!(format!("{err:#}").contains(bad), "{url}: {err:#}");
            }
            let three = table("a", "b.c.d");
            if url.starts_with("sqlserver")
                || url.starts_with("oracle")
                || url.starts_with("postgresql")
            {
                let cdc = one(url, &three, Some("cdc"));
                assert_eq!(cdc.decisions.skipped, ["b.c.d"], "{url}: {}", cdc.text);
            }
            let ok = one(url, &table("public", good), Some("cdc"));
            assert!(ok.decisions.skipped.is_empty(), "{url}: {}", ok.text);
            assert!(ok.text.contains("mode: cdc"), "{url}: {}", ok.text);
            crate::config::Config::from_yaml(&ok.text)
                .unwrap_or_else(|e| panic!("{e:#}\n{}", ok.text));
            if !url.starts_with("mongodb") {
                for mode in [None, Some("full")] {
                    let batch = one(url, &table("public", "my-coll"), mode);
                    assert!(
                        batch.decisions.skipped.is_empty(),
                        "{url} {mode:?}: {}",
                        batch.text
                    );
                }
            }
        }
        let url = "mysql://u@h/db";
        let tables = [
            table("public", "a_ok"),
            table("public", "B-bad"),
            table("public", "c_ok"),
        ];
        let mixed = scaffold_schema(
            &tables,
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            "schema x",
            &InitYamlDestination::default(),
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        assert_eq!(mixed.decisions.skipped, ["B-bad"], "{}", mixed.text);
        assert!(crate::init::refuse_nothing_exportable(&mixed.decisions, 3).is_ok());
    }

    #[test]
    fn a_skip_reason_holding_line_breaks_stays_one_comment_and_injects_no_yaml() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let mut bad = make_table(vec![col("ID", "bigint")]);
        bad.table = "DOCS".into();
        bad.cdc_unmineable = Some(
            "column \"A\nexports:\n- name: injected\r\u{2028}b: 1\u{85}c: 2\" cannot be mined"
                .into(),
        );
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let out = scaffold_schema(
            &[bad, plain],
            crate::init::source_type_of(url).unwrap(),
            &crate::init::SourceProvenance::Inline,
            "schema APP",
            &InitYamlDestination::default(),
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        let cfg = crate::config::Config::from_yaml(&out.text)
            .unwrap_or_else(|e| panic!("{e:#}\n{}", out.text));
        assert_eq!(cfg.exports.len(), 1, "{}", out.text);
        assert!(!out.text.contains("injected\n"), "{}", out.text);
        assert_eq!(
            out.text
                .lines()
                .filter(|l| l.contains("SKIPPED DOCS"))
                .count(),
            1,
            "{}",
            out.text
        );
    }

    /// A table whose name cannot be a `table:` shortcut (a hyphen here) cannot be a backfill recipe.
    #[test]
    fn whole_db_cdc_leaves_an_unshortcuttable_table_out_of_the_stream_and_says_so() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let yaml = generate_schema_config(
            &[mk("orders"), mk("user-events"), mk("items")],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(yaml.contains("# SKIPPED user-events"), "{yaml}");
        assert!(
            yaml.contains("tables: [orders, items]"),
            "the stream captures only the recipe-readable tables:\n{yaml}"
        );
        assert!(!yaml.contains("table: user-events"), "{yaml}");
        let cfg = crate::config::Config::from_yaml(&yaml)
            .expect("the scaffold must be a config rivet accepts");
        assert_eq!(cfg.exports.len(), 3, "two recipes + the stream");
    }

    /// The ungated-name skip comment names a collection for MongoDB and a plain table elsewhere.
    #[test]
    fn the_ungated_name_skip_comment_names_a_collection_only_on_mongo() {
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "my-coll".into(),
            row_estimate: 1,
            total_bytes: None,
            columns: vec![],
        };
        let mut d = ScaffoldDecisions::default();
        let mongo = skip_ungated_name(&mut d, &info, SourceType::Mongo);
        assert!(mongo.contains("# SKIPPED collection my-coll:"), "{mongo}");
        let mysql = skip_ungated_name(&mut d, &info, SourceType::Mysql);
        assert!(mysql.contains("# SKIPPED my-coll:"), "{mysql}");
        assert!(!mysql.contains("collection"), "{mysql}");
    }

    /// A MySQL schema whose every table fails the `table:` gate has no per-table fallback left.
    #[test]
    fn whole_db_cdc_on_mysql_of_only_ungated_tables_leaves_every_one_out_and_is_refused() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let out = scaffold_schema(
            &[mk("2024_orders"), mk("2025_orders")],
            crate::init::source_type_of("mysql://rivet:rivet@localhost/app").unwrap(),
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        assert_eq!(out.decisions.skipped, ["2024_orders", "2025_orders"]);
        assert!(!out.text.contains("mode: cdc"), "{}", out.text);
        let err = crate::init::refuse_nothing_exportable(&out.decisions, 2)
            .expect_err("every table left out");
        crate::error::assert_coded(&err, "RIVET_INIT_NOTHING_EXPORTABLE", 5);
    }
}
