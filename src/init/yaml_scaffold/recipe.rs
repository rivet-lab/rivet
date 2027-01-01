//! Which table names the short `table:` form can carry, and which mode it runs in.

use crate::config::SourceType;
use crate::init::{TableInfo, TableStrategy};
use crate::source::init::{CdcBaseline, Unquoted};

/// Mirror of the validation in [`crate::config::models::validate_table_shortcut_ident`].
pub(super) fn quote_ident(part: &str, source_type: SourceType) -> String {
    crate::sql::dialect::quote_for_source(source_type, part)
}

/// The quoted relation an export of `info` reads, quoted per part before the parts are joined, so a dot inside a name stays inside it.
pub(super) fn quote_relation(info: &TableInfo, source_type: SourceType) -> String {
    let table = quote_ident(&info.table, source_type);
    if qualified_table_of(info, source_type) == info.table {
        table
    } else {
        format!("{}.{table}", quote_ident(&info.schema, source_type))
    }
}

fn is_simple_pg_ident(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.is_empty() || parts.len() > 2 {
        return false;
    }
    parts.iter().all(|p| {
        let mut chars = p.chars();
        match chars.next() {
            Some(c) if c.is_ascii_lowercase() || c == '_' => {
                chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            }
            _ => false,
        }
    })
}

/// Whether `qualified` can be a `table:` shortcut at all.
pub(super) fn table_shortcut_shape_ok(qualified: &str) -> bool {
    let parts: Vec<&str> = qualified.split('.').collect();
    parts.len() <= 2
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
}

/// Can this table be a backfill RECIPE — read by `table:` on `source_type`?
pub(super) fn recipe_readable(info: &TableInfo, source_type: SourceType) -> bool {
    let name = &info.table;
    table_shortcut_shape_ok(name) && unquoted_addresses_itself(name, source_type)
}

/// Does a CDC stream over `infos` on `source_type` take its baseline from batch recipes (`backfill: auto`)?
pub(super) fn recipe_baseline_engine(infos: &[TableInfo], source_type: SourceType) -> bool {
    match crate::engines::of(source_type).init().cdc_baseline {
        CdcBaseline::Recipes => true,
        CdcBaseline::RecipesInPublic => infos.iter().all(TableInfo::found_by_its_bare_name),
        CdcBaseline::Snapshot => false,
    }
}

/// Does a CDC export of the only table `info` read its baseline through a paged recipe?
pub(super) fn sole_table_recipe_baseline(
    info: &TableInfo,
    source_type: SourceType,
    qualified_table: &str,
) -> bool {
    recipe_baseline_engine(std::slice::from_ref(info), source_type)
        && recipe_readable(info, source_type)
        && recipe_mode(info) == "chunked"
        && qualified_table.rsplit('.').next() != Some("snapshot")
}

/// The read strategy a table's backfill RECIPE gets: paged when it can be, `full` otherwise.
pub(super) fn recipe_mode(info: &TableInfo) -> &'static str {
    if info.keysettable_pk_column().is_some() || info.best_chunk_column().is_some() {
        "chunked"
    } else {
        "full"
    }
}

/// The relation name an export of `info` addresses on `source_type`.
pub(super) fn qualified_table_of(info: &TableInfo, source_type: SourceType) -> String {
    if info.found_by_its_bare_name()
        || !crate::engines::of(source_type).init().relation_names_schema
    {
        info.table.clone()
    } else {
        format!("{}.{}", info.schema, info.table)
    }
}

/// Whether `info` can be exported through the `table:` shortcut on `source_type`, which keyset requires.
pub(crate) fn table_form_ok(info: &TableInfo, source_type: SourceType) -> bool {
    let qualified = qualified_table_of(info, source_type);
    let shape_ok = table_shortcut_shape_ok(&qualified);
    shape_ok && unquoted_addresses_itself(&qualified, source_type)
}

/// Whether `name` written UNQUOTED resolves to the catalog name itself on `source_type` (PG folds lower, Oracle upper).
fn unquoted_addresses_itself(name: &str, source_type: SourceType) -> bool {
    match crate::engines::of(source_type).init().unquoted {
        Unquoted::FoldsLower => is_simple_pg_ident(name),
        Unquoted::FoldsUpper => name == name.to_uppercase(),
        Unquoted::AsWritten => true,
    }
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::config::dial::DialPosture;
    use crate::init::yaml_scaffold::recipe::{
        is_simple_pg_ident, quote_relation, recipe_mode, recipe_readable, table_form_ok,
    };
    use crate::init::yaml_scaffold::test_support::{col, keyed_table, make_table, one_table};
    use crate::init::yaml_scaffold::{generate_schema_config, scaffold_schema};
    use crate::init::{ColumnInfo, InitYamlDestination, TableInfo};

    /// Round-7 HIGH: a catalog name that is not its own lowercase fold must NEVER become an unquoted `table:`/`FROM` (PG folds it to the OTHER table, silently exporting wrong rows with every check green).
    #[test]
    fn a_mixed_case_name_is_not_a_simple_ident_and_quotes_per_engine() {
        assert!(is_simple_pg_ident("public.orders"));
        assert!(!is_simple_pg_ident("public.CaseTwin"));
        assert!(!is_simple_pg_ident("Orders"));
        let rel = |schema: &str, table: &str, st: SourceType| {
            let info = TableInfo {
                cdc_capture_instance: None,
                hidden: false,
                cdc_unmineable: None,
                density: None,
                schema: schema.into(),
                table: table.into(),
                row_estimate: 0,
                total_bytes: None,
                columns: vec![],
            };
            quote_relation(&info, st)
        };
        assert_eq!(
            rel("sales", "CaseTwin", SourceType::Postgres),
            "\"sales\".\"CaseTwin\""
        );
        assert_eq!(
            rel("public", "CaseTwin", SourceType::Postgres),
            "\"CaseTwin\""
        );
        assert_eq!(rel("dbo", "Order", SourceType::Mssql), "[dbo].[Order]");
        assert_eq!(
            rel("shop", "a.t", SourceType::Mysql),
            "`a.t`",
            "a MySQL table is addressed bare, and its own dot stays inside the quotes"
        );
        assert_eq!(rel("dbo", "dot.t", SourceType::Mssql), "[dbo].[dot.t]");
    }

    /// A recipe reads by `table:` when its name passes the shortcut gate.
    #[test]
    fn recipe_readability_and_mode_follow_the_engine_and_the_key() {
        let mk = |table: &str, cols: Vec<ColumnInfo>| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: cols,
        };
        let pk = |ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col("id", ty)
        };
        assert!(recipe_readable(
            &mk("Orders", vec![pk("bigint")]),
            SourceType::Mysql
        ));
        assert!(!recipe_readable(
            &mk("Orders", vec![pk("bigint")]),
            SourceType::Postgres
        ));
        assert!(recipe_readable(
            &mk("orders", vec![pk("bigint")]),
            SourceType::Postgres
        ));
        assert!(!recipe_readable(
            &mk("2024_orders", vec![pk("bigint")]),
            SourceType::Mysql
        ));
        assert_eq!(recipe_mode(&mk("orders", vec![pk("uuid")])), "chunked");
        assert_eq!(recipe_mode(&mk("orders", vec![pk("bigint")])), "chunked");
        assert_eq!(recipe_mode(&mk("audit", vec![col("note", "text")])), "full");
    }

    /// The one-stream form is for `--mode cdc` over TWO OR MORE tables on MySQL or an all-`public` PostgreSQL schema.
    #[test]
    fn an_oracle_mixed_case_name_is_never_an_unquoted_table() {
        let mk = |schema: &str, table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: schema.into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("ID", "bigint")],
        };
        assert!(table_form_ok(&mk("RIVET", "ORDERS"), SourceType::Oracle));
        assert!(!table_form_ok(
            &mk("RIVET", "Orders_Mx"),
            SourceType::Oracle
        ));
        assert!(!table_form_ok(&mk("rivet", "ORDERS"), SourceType::Oracle));
        assert!(table_form_ok(&mk("dbo", "Orders_Mx"), SourceType::Mssql));
        assert!(!recipe_readable(
            &mk("RIVET", "Orders_Mx"),
            SourceType::Oracle
        ));
    }

    /// A `public` schema with NO recipe-readable table (every name CamelCase on PostgreSQL.
    #[test]
    fn whole_db_cdc_with_no_readable_table_falls_back_to_the_per_table_scaffold() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "public".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            }],
        };
        let yaml = generate_schema_config(
            &[mk("Orders"), mk("Items")],
            "postgresql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "PostgreSQL schema \"public\"",
            &InitYamlDestination::default(),
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("backfill: auto"),
            "no recipe can exist, so no baseline claim:\n{yaml}"
        );
        assert!(
            !yaml.contains("tables: ["),
            "no consolidated stream over nothing:\n{yaml}"
        );
        assert_eq!(
            yaml.matches("mode: cdc").count(),
            2,
            "one per-table cdc export each:\n{yaml}"
        );
    }

    /// One MySQL or PostgreSQL table that can be paged gets the recipe-and-stream shape a pair of tables gets.
    #[test]
    fn a_one_table_cdc_scaffold_reads_its_baseline_through_a_paged_recipe() {
        for (url, schema) in [
            ("mysql://u:p@h/db", "db"),
            ("postgresql://u:p@h/db", "public"),
        ] {
            let (yaml, cfg) = one_table(
                url,
                &keyed_table(schema, "orders", 5_000_000),
                "cdc",
                &InitYamlDestination::default(),
            );
            assert!(!yaml.contains("initial: snapshot"), "{url}:\n{yaml}");
            assert!(yaml.contains("backfill: auto"), "{url}:\n{yaml}");
            let stream = cfg
                .exports
                .iter()
                .find(|e| e.mode == crate::config::ExportMode::Cdc)
                .expect("the cdc export");
            let pairs = crate::config::resolve_backfill(stream, &cfg.exports)
                .unwrap_or_else(|e| panic!("{url}: the recipe pairs: {e}\n{yaml}"));
            let recipe = crate::config::backfill_recipe_for(&pairs, "orders").expect("paired");
            assert_eq!(recipe.chunk_key_lead(), Some("id"), "{url}:\n{yaml}");
            assert!(recipe.table.is_some() && recipe.query.is_none(), "{yaml}");
        }
    }

    /// A one-table schema scaffold in CDC mode pages its baseline, a two-table one does not take the sole-table shape.
    #[test]
    fn a_schema_scaffold_of_one_table_takes_the_sole_table_baseline() {
        let one = scaffold_schema(
            &[keyed_table("public", "orders", 5_000_000)],
            crate::init::source_type_of("postgresql://u:p@h/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            "s",
            &InitYamlDestination::default(),
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        assert!(one.text.contains("backfill: auto"), "{}", one.text);
        assert!(!one.text.contains("initial: snapshot"), "{}", one.text);
    }

    /// A one-table CDC scaffold that cannot be paged, or sits on another engine, keeps its single `initial.
    #[test]
    fn a_one_table_cdc_scaffold_keeps_its_snapshot_where_no_recipe_applies() {
        let unpageable = TableInfo {
            table: "audit".into(),
            ..make_table(vec![col("note", "text")])
        };
        let keyed = keyed_table("public", "orders", 5_000_000);
        let other_schema = TableInfo {
            schema: "sales".into(),
            ..keyed.clone()
        };
        let cases: [(&str, &TableInfo); 6] = [
            ("mysql://u:p@h/db", &unpageable),
            ("postgresql://u:p@h/db", &unpageable),
            ("sqlserver://u:p@h/db", &keyed),
            ("oracle://u:p@h/db", &keyed),
            ("mongodb://u:p@h/db", &keyed),
            ("postgresql://u:p@h/db", &other_schema),
        ];
        for (url, info) in cases {
            let (yaml, cfg) = one_table(url, info, "cdc", &InitYamlDestination::default());
            assert!(yaml.contains("initial: snapshot"), "{url}:\n{yaml}");
            assert!(!yaml.contains("backfill:"), "{url}:\n{yaml}");
            assert_eq!(cfg.exports.len(), 1, "{url}:\n{yaml}");
        }
    }
}
