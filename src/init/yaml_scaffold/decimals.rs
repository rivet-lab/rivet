//! The `columns:` lines of a decimal the catalog gives no bound for.

use crate::init::TableInfo;
use crate::init::yaml_scaffold::yaml_text::{yaml_double_quote, yaml_quote_if_needed};

/// Return true for column data types that Rivet cannot safely auto-map without explicit precision/scale (NUMERIC / DECIMAL family).
fn is_decimal_type(data_type: &str) -> bool {
    let t = data_type.to_ascii_lowercase();
    t == "numeric" || t == "decimal"
}

/// `true` when the table exports at least one `DECIMAL`/`NUMERIC` column whose precision/scale are missing from introspection (`numeric` without `(p,s)` in DDL).
pub(in crate::init) fn table_has_unbounded_decimal_columns(info: &TableInfo) -> bool {
    info.columns.iter().any(|c| {
        is_decimal_type(&c.data_type)
            && !matches!(
                (c.numeric_precision.as_ref(), c.numeric_scale.as_ref()),
                (Some(_), Some(_))
            )
    })
}

/// Default `decimal(p,s)` when DDL has no `(precision, scale)` for `numeric`/`decimal`.
const INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION: u32 = 38;

const INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE: u32 = 18;

/// Present on generated `columns:` lines that use the default above — `rivet init` reminds on stderr.
pub(crate) const INIT_DECIMAL_REVIEW_MARKER: &str = "# REVIEW:";

fn init_default_decimal_yaml_line(col_name: &str) -> String {
    format!(
        "      {}: decimal({},{})  # REVIEW: DDL has no numeric(p,s); edit to the real decimal(p,s) or change the column type — values outside this bound may truncate or fail export.",
        yaml_quote_if_needed(col_name),
        INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION,
        INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE,
    )
}

/// The `decimal(p,s)` that holds every value of a declared `numeric(p,s)`, or none when the declared type needs more digits than one has.
fn decimal_holding(precision: u32, scale: i32) -> Option<String> {
    let fits = |p: u32, s: u32, most: u32| (p <= most).then(|| format!("decimal({p},{s})"));
    if seeded!("init-decimal-as-declared", true, false) {
        return Some(format!("decimal({precision},{scale})"));
    }
    match u32::try_from(scale) {
        Ok(s) if s <= precision => fits(precision, s, 76),
        Ok(s) => fits(s, s, 38),
        Err(_) => fits(precision + scale.unsigned_abs(), 0, 38),
    }
}

/// `columns:` overrides for NUMERIC/DECIMAL columns so the export doesn't fail with "precision/scale unavailable"; a declared type no decimal holds gets none and is exported as text.
pub(super) fn decimal_override_lines(info: &TableInfo) -> Vec<String> {
    let mut lines: Vec<String> = info
        .columns
        .iter()
        .filter(|c| is_decimal_type(&c.data_type))
        .filter_map(|col| match (col.numeric_precision, col.numeric_scale) {
            (Some(p), Some(s)) => decimal_holding(p, s).map(|decimal| {
                format!(
                    "      {}: {decimal}",
                    seeded!(
                        "init-column-key-unquoted",
                        col.name.clone(),
                        yaml_quote_if_needed(&col.name)
                    )
                )
            }),
            _ => Some(init_default_decimal_yaml_line(&col.name)),
        })
        .collect();
    if !lines.is_empty() {
        lines.insert(0, "    columns:".to_string());
    }
    lines
}

/// `columns:` overrides for the multiplex — decimal columns across ALL tables, keyed by qualified `"<table>.<column>"` so a same-named column in two tables never collides (a bare key would apply to every table that has it).
pub(super) fn cdc_multiplex_column_lines(infos: &[TableInfo]) -> Vec<String> {
    let mut body = Vec::new();
    for info in infos {
        for col in info
            .columns
            .iter()
            .filter(|c| is_decimal_type(&c.data_type))
        {
            let key = yaml_double_quote(&format!("{}.{}", info.table, col.name));
            match (col.numeric_precision, col.numeric_scale) {
                (Some(p), Some(s)) => {
                    body.extend(decimal_holding(p, s).map(|d| format!("      {key}: {d}")))
                }
                _ => body.push(format!(
                    "      {key}: decimal({},{})  {INIT_DECIMAL_REVIEW_MARKER} DDL has no numeric(p,s); edit to the real decimal(p,s).",
                    INIT_UNBOUNDED_DECIMAL_DEFAULT_PRECISION, INIT_UNBOUNDED_DECIMAL_DEFAULT_SCALE
                )),
            }
        }
    }
    let mut lines = Vec::new();
    if !body.is_empty() {
        lines.push("    columns:".to_string());
        lines.extend(body);
    }
    lines
}

#[cfg(test)]
mod tests {
    use crate::init::yaml_scaffold::decimals::{
        cdc_multiplex_column_lines, decimal_override_lines,
    };
    use crate::init::yaml_scaffold::generate_config;
    use crate::init::yaml_scaffold::test_support::{col, decimal_col, hostile_engines, make_table};
    use crate::init::{ColumnInfo, InitYamlDestination};

    fn unbounded_col(name: &str) -> ColumnInfo {
        col(name, "numeric")
    }

    #[test]
    fn decimal_with_precision_emits_override() {
        let info = make_table(vec![col("id", "bigint"), decimal_col("amount", 18, 2)]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(yaml.contains("    columns:"), "columns block missing");
        assert!(
            yaml.contains("      amount: decimal(18,2)"),
            "decimal override missing:\n{yaml}"
        );
        assert!(
            !yaml.contains("id:"),
            "non-decimal column must not appear in columns block"
        );
    }

    #[test]
    fn unbounded_decimal_emits_default_with_review_marker() {
        let info = make_table(vec![col("id", "bigint"), unbounded_col("price")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            yaml.contains("# NOTE: some exports use default decimal"),
            "header NOTE missing:\n{yaml}"
        );
        assert!(
            yaml.contains("      price: decimal(38,18)  # REVIEW:"),
            "default decimal with REVIEW missing:\n{yaml}"
        );
    }

    #[test]
    fn no_decimal_columns_no_columns_block() {
        let info = make_table(vec![col("id", "bigint"), col("label", "text")]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "postgresql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            None,
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("    columns:"),
            "columns block must not appear:\n{yaml}"
        );
    }

    /// A declared scale past the precision or below zero is written as the decimal that holds its values, for a table and for a stream, and as nothing when none does.
    #[test]
    fn a_decimal_override_holds_every_value_of_the_declared_type() {
        let declared = [
            (18, 2, Some("decimal(18,2)")),
            (76, 76, Some("decimal(76,76)")),
            (77, 2, None),
            (5, 7, Some("decimal(7,7)")),
            (2, 38, Some("decimal(38,38)")),
            (38, 39, None),
            (5, -2, Some("decimal(7,0)")),
            (36, -2, Some("decimal(38,0)")),
            (36, -3, None),
        ];
        for (p, s, want) in declared {
            let info = make_table(vec![decimal_col("amount", p, s)]);
            let of = |lines: Vec<String>, key: &str| {
                let got = want.map(|d| vec!["    columns:".into(), format!("      {key}: {d}")]);
                assert_eq!(lines, got.unwrap_or_default(), "numeric({p},{s})");
            };
            of(decimal_override_lines(&info), "amount");
            let stream = format!("\"{}.amount\"", info.table);
            of(cdc_multiplex_column_lines(&[info]), &stream);
        }
    }

    /// A decimal override key is the column it names, whatever indicator, space or line break the name holds.
    #[test]
    fn a_decimal_override_key_is_exactly_the_column_it_names() {
        let names = [
            "#tag",
            "x ",
            " x",
            "&a x",
            "*a",
            "!t",
            "- a",
            "? a",
            "a: b",
            "a #b",
            "|",
            ">",
            "%d",
            "@a",
            "`a",
            "{a}",
            "[a]",
            "a,b",
            "1",
            "1.5",
            "true",
            "null",
            "~",
            "a\tb",
            "a\u{85}b",
            "a\u{2028}b",
            "a\u{feff}b",
            "amt\n  \"q\": 1",
        ];
        let dest = InitYamlDestination::default();
        for (engine, url, schema) in hostile_engines() {
            for name in names {
                for bounded in [true, false] {
                    for mode in [None, Some("chunked"), Some("incremental")] {
                        let mut info = make_table(vec![
                            ColumnInfo {
                                is_primary_key: true,
                                ..col("id", "bigint")
                            },
                            ColumnInfo {
                                numeric_precision: bounded.then_some(10),
                                numeric_scale: bounded.then_some(2),
                                ..col(name, "numeric")
                            },
                            col("updated_at", "timestamp"),
                        ]);
                        info.schema = (*schema).into();
                        info.table = "orders".into();
                        info.row_estimate = 200_000;
                        let yaml = generate_config(
                            &info,
                            url,
                            &crate::init::SourceProvenance::Inline,
                            &dest,
                            mode,
                            None,
                        )
                        .unwrap();
                        let at = format!("{engine} {name:?} bounded={bounded} {mode:?}\n{yaml}");
                        let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&yaml)
                            .unwrap_or_else(|e| panic!("the scaffold must parse ({e}): {at}"));
                        let cols = doc["exports"][0]["columns"]
                            .as_mapping()
                            .unwrap_or_else(|| panic!("no columns override: {at}"));
                        let keys: Vec<&str> = cols.keys().filter_map(|k| k.as_str()).collect();
                        assert_eq!(keys, [name], "{at}");
                    }
                }
            }
        }
    }
}
