//! The byte-shaping projection of a plan: every field that decides the bytes of the parts a run writes, derived from the plan itself.

use std::collections::BTreeSet;

use serde_json::Value;
use xxhash_rust::xxh3::xxh3_64;

use crate::plan::ResolvedRunPlan;
use crate::state::RunShape;

/// Plan fields that do not shape the bytes a run writes; a field absent here is pinned by default.
pub(crate) const NOT_SHAPING: &[&str] = &[
    "export_name",
    "bytes_read",
    "nulled_cells",
    "window_day",
    "parts_landed",
    "source_table",
    "query_template",
    "catalog_query",
    "destination_written",
    "is_split_unit",
    "split_window",
    "single_pass_of",
    "collection_incarnation",
    "found_tables",
    "days_not_checked",
    "strategy",
    "destination",
    "quality",
    "tuning",
    "validate",
    "reconcile",
    "resume",
    "verify",
    "source",
    "schema_drift_policy",
    "shape_drift_warn_factor",
    "upload_parallelism",
];

/// Plan fields that shape the bytes a run writes, recorded even when the plan omits them.
pub(crate) const SHAPING: &[&str] = &[
    "base_query",
    "format",
    "compression",
    "compression_level",
    "max_file_size_bytes",
    "skip_empty",
    "meta_columns",
    "column_overrides",
    "parquet",
    "partition_rollover",
];

/// The config key an operator edits to change a plan field, where it is not the field's own name.
const KEYS: &[(&str, &str)] = &[
    ("base_query", "query"),
    ("column_overrides", "columns"),
    ("max_file_size_bytes", "max_file_size"),
];

/// `value` with every object's keys in sorted order, as one string.
fn canonical(value: &Value) -> String {
    #[expect(clippy::wildcard_enum_match_arm)]
    match value {
        Value::Object(map) => {
            let sorted: BTreeSet<&String> = map.keys().collect();
            let fields: Vec<String> = sorted
                .into_iter()
                .map(|k| format!("{}:{}", Value::from(k.as_str()), canonical(&map[k])))
                .collect();
            format!("{{{}}}", fields.join(","))
        }
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(canonical).collect();
            format!("[{}]", items.join(","))
        }
        other => other.to_string(),
    }
}

/// The digest of one plan field; a field the plan omits has its own.
fn digest(value: Option<&Value>) -> String {
    let text = value.map_or_else(|| "absent".to_string(), canonical);
    format!("{:016x}", xxh3_64(text.as_bytes()))
}

impl ResolvedRunPlan {
    /// What shapes the bytes this plan writes: a digest per field that is not listed as non-shaping, by the config key that sets it.
    pub(crate) fn run_shape(&self) -> RunShape {
        #[expect(clippy::expect_used)]
        let mut fields: serde_json::Map<String, Value> = serde_json::to_value(self)
            .and_then(serde_json::from_value)
            .expect("a plan serializes as an object: sealed plans hold the same bytes");
        fields.insert(
            "base_query".into(),
            Value::from(self.query_template.as_deref().unwrap_or(&self.base_query)),
        );
        let names: BTreeSet<&str> = fields
            .keys()
            .map(String::as_str)
            .filter(|name| !NOT_SHAPING.contains(name))
            .chain(SHAPING.iter().copied())
            .collect();
        let tables = self.tables_found();
        let picked = tables.iter().filter(|t| !t.written);
        let picked: Vec<String> = picked.map(|t| t.name()).collect();
        let found = (!picked.is_empty())
            .then(|| ("source.url".to_string(), digest(Some(&Value::from(picked)))));
        let database = tables.iter().find_map(|t| t.database.as_deref());
        let database = database.map(|name| {
            (
                "source.database".to_string(),
                digest(Some(&Value::from(name))),
            )
        });
        let numbers = tables.iter().filter_map(|table| {
            let number = digest(Some(&Value::from(table.number.as_deref()?)));
            Some((crate::state::source_table_field(&table.name()), number))
        });
        RunShape::new(
            names
                .into_iter()
                .map(|name| {
                    let key = KEYS
                        .iter()
                        .find(|(field, _)| *field == name)
                        .map_or(name, |(_, key)| key);
                    (key.to_string(), digest(fields.get(name)))
                })
                .chain(found)
                .chain(database)
                .chain(numbers)
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{CompressionType, FormatType};
    use crate::plan::ResolvedRunPlan;
    use crate::plan::shape::{KEYS, NOT_SHAPING, SHAPING};
    use crate::plan::test_support::test_plan;
    use crate::state::FoundTable;
    use std::collections::BTreeSet;

    /// The field names of `ResolvedRunPlan`, read from its declaration.
    fn plan_fields() -> Vec<String> {
        let source = include_str!("contract.rs");
        let start = source
            .find("pub struct ResolvedRunPlan {")
            .expect("the plan struct");
        source[start..]
            .lines()
            .skip(1)
            .take_while(|l| *l != "}")
            .filter_map(|l| l.strip_prefix("    pub "))
            .filter_map(|l| l.split_once(':').map(|(name, _)| name.to_string()))
            .collect()
    }

    #[test]
    fn every_plan_field_is_listed_as_shaping_or_not_exactly_once() {
        let fields = plan_fields();
        assert!(fields.len() > 20, "the declaration was read: {fields:?}");
        for field in &fields {
            let listed = u8::from(NOT_SHAPING.contains(&field.as_str()))
                + u8::from(SHAPING.contains(&field.as_str()));
            assert_eq!(
                listed, 1,
                "plan field `{field}` must be in exactly one of SHAPING and NOT_SHAPING (src/plan/shape.rs)"
            );
        }
        for listed in NOT_SHAPING.iter().chain(SHAPING) {
            assert!(
                fields.iter().any(|f| f == listed),
                "`{listed}` is listed in src/plan/shape.rs but is no field of the plan"
            );
        }
    }

    #[test]
    fn the_projection_records_exactly_the_shaping_fields() {
        let keys: BTreeSet<String> = test_plan().run_shape().names();
        let want: BTreeSet<String> = SHAPING
            .iter()
            .map(|f| {
                KEYS.iter()
                    .find(|(field, _)| field == f)
                    .map_or(*f, |(_, key)| key)
                    .to_string()
            })
            .collect();
        assert_eq!(keys, want);
    }

    /// The number of each table a run read is part of its shape, by the table's name, whoever picked its schema.
    #[test]
    fn a_run_over_a_table_created_again_has_another_shape() {
        let numbered = |schema: &str, number: &str| {
            let mut plan = test_plan();
            let number = Some(number.to_string());
            plan.found_tables = vec![FoundTable::new(schema, Some(schema), "t", number)];
            plan.run_shape()
        };
        let was = numbered("mta", "7");
        assert_eq!(numbered("mta", "7"), was);
        assert_eq!(
            numbered("mta", "8").changed_from(&was),
            ["source table mta.t"]
        );
        assert!(numbered("mtb", "8").changed_from(&was).is_empty());
        assert!(test_plan().run_shape().changed_from(&was).is_empty());
    }

    /// The schemas a run found its tables in are part of its shape once they are known.
    #[test]
    fn a_run_in_another_schema_has_another_shape() {
        let found_in = |schema: &str, written: Option<&str>| {
            let mut plan = test_plan();
            plan.found_tables = vec![FoundTable::new(schema, written, "t", None)];
            plan.run_shape()
        };
        assert_eq!(found_in("mta", None), found_in("mta", None));
        assert_ne!(found_in("mta", None), found_in("mtb", None));
        assert_eq!(found_in("mta", Some("mta")), test_plan().run_shape());
        assert!(found_in("mta", None).names().contains("source.url"));
    }

    /// The database the server names is part of a run's shape, and a shape that names none is no other.
    #[test]
    fn a_run_in_another_database_has_another_shape() {
        let within = |database: Option<&str>| {
            let mut plan = test_plan();
            plan.found_tables = vec![FoundTable {
                database: database.map(str::to_string),
                ..FoundTable::new("dbo", Some("dbo"), "t", None)
            }];
            plan.run_shape()
        };
        let was = within(Some("Shop"));
        let moved = within(Some("shop"));
        assert_eq!(moved.changed_from(&was), ["source.database"]);
        assert!(within(None).changed_from(&was).is_empty());
        assert!(was.changed_from(&within(None)).is_empty());
    }

    /// On MySQL a name written without a database is bound to the one the URL names, as it is spelled there.
    #[test]
    fn a_bare_mysql_name_is_found_in_the_database_of_the_url() {
        let found = |database: &str, query: &str| {
            let mut plan = test_plan();
            plan.source.source_type = crate::config::SourceType::Mysql;
            plan.source.url = Some(format!("mysql://u:p@h:3306/{database}").into());
            plan.base_query = crate::sql::Statement::in_test(query);
            plan.tables_found()
        };
        let bare = "SELECT * FROM t JOIN ref.u ON 1 = 1";
        let t = |database| vec![FoundTable::new(database, None, "t", None)];
        assert_eq!(found("Shop", bare), t("Shop"));
        assert_eq!(found("shop?ssl=true", bare), t("shop"));
        assert_eq!(found("Shop", "SELECT * FROM ref.u"), vec![]);
        assert_eq!(found("", bare), vec![]);
    }

    #[test]
    fn each_shaping_field_edited_changes_the_shape_and_no_other_does() {
        let base = test_plan();
        type Edit = Box<dyn Fn(&mut ResolvedRunPlan)>;
        let edits: Vec<(&str, Edit)> = vec![
            (
                "query",
                Box::new(|p| p.base_query = crate::sql::Statement::in_test("SELECT 2")),
            ),
            ("format", Box::new(|p| p.format = FormatType::Csv)),
            (
                "compression",
                Box::new(|p| p.compression = CompressionType::Zstd),
            ),
            (
                "compression_level",
                Box::new(|p| p.compression_level = Some(3)),
            ),
            (
                "max_file_size",
                Box::new(|p| p.max_file_size_bytes = Some(1 << 20)),
            ),
            ("skip_empty", Box::new(|p| p.skip_empty = true)),
            (
                "meta_columns",
                Box::new(|p| p.meta_columns.exported_at = true),
            ),
            (
                "columns",
                Box::new(|p| {
                    p.column_overrides
                        .insert("a".into(), crate::types::RivetType::Int64);
                }),
            ),
            (
                "parquet",
                Box::new(|p| p.parquet = Some(Default::default())),
            ),
        ];
        for (key, edit) in &edits {
            let mut edited = base.clone();
            edit(&mut edited);
            let changed = edited.run_shape();
            let was = base.run_shape();
            assert_eq!(changed.changed_from(&was), vec![*key], "editing `{key}`");
        }
        let mut quiet = base.clone();
        quiet.validate = true;
        quiet.resume = true;
        quiet.reconcile = true;
        quiet.tuning.throttle_ms = 7;
        quiet.shape_drift_warn_factor = 2.0;
        quiet.upload_parallelism = Some(4);
        quiet.export_name = "other".into();
        assert!(quiet.run_shape().changed_from(&base.run_shape()).is_empty());
    }

    #[test]
    fn a_value_substituted_into_the_query_is_not_an_edit() {
        let mut a = test_plan();
        a.query_template = Some("SELECT ${n}".into());
        a.base_query = crate::sql::Statement::in_test("SELECT 1");
        let mut b = a.clone();
        b.base_query = crate::sql::Statement::in_test("SELECT 2");
        assert_eq!(
            b.run_shape().changed_from(&a.run_shape()),
            Vec::<&str>::new()
        );
        b.query_template = Some("SELECT ${n} + 1".into());
        assert_eq!(b.run_shape().changed_from(&a.run_shape()), vec!["query"]);
    }

    #[test]
    fn column_overrides_digest_does_not_depend_on_insertion_order() {
        use crate::types::RivetType;
        let mut a = test_plan();
        let mut b = test_plan();
        for name in ["a", "b", "c", "d", "e", "f"] {
            a.column_overrides.insert(name.into(), RivetType::Int64);
        }
        for name in ["f", "e", "d", "c", "b", "a"] {
            b.column_overrides.insert(name.into(), RivetType::Int64);
        }
        assert_eq!(a.run_shape(), b.run_shape());
    }
}
