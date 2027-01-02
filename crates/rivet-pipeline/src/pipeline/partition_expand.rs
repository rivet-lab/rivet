//! Value-based output partitioning expansion (`partition_by`).

use std::collections::BTreeMap;
use std::path::Path;

use crate::config::{ExportConfig, SourceConfig};
use crate::destination::placeholder;
use crate::error::Result;
use crate::pipeline::chunked::detect::day_bound;
use crate::plan::partition::{self, HIVE_NULL_PARTITION};
use crate::sql::{KeyEnd, Statement, aggregate_sql};

/// Replace every `partition_by` export in `selected` with its per-bucket child exports.
pub(crate) fn expand_partitioned_exports(
    engines: crate::source::engine_interface::Engines,
    selected: &[&ExportConfig],
    source: &SourceConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
) -> Result<Vec<ExportConfig>> {
    let mut out: Vec<ExportConfig> = Vec::with_capacity(selected.len());
    for export in selected {
        match export.partition_by.as_deref() {
            None => out.push((*export).clone()),
            Some(col) => expand_one(engines, export, col, source, config_dir, params, &mut out)?,
        }
    }
    Ok(out)
}

/// True when any export in the slice requests partitioning.
pub(crate) fn any_partitioned(selected: &[&ExportConfig]) -> bool {
    selected.iter().any(|e| e.partition_by.is_some())
}

fn expand_one(
    engines: crate::source::engine_interface::Engines,
    export: &ExportConfig,
    col: &str,
    source: &SourceConfig,
    config_dir: &Path,
    params: Option<&BTreeMap<String, String>>,
    out: &mut Vec<ExportConfig>,
) -> Result<()> {
    let mut src = engines.create_source(source)?;
    src.limit_statements(crate::plan::build::question_limits(source, export))?;
    let projected =
        crate::plan::build::project_table_read(Some(src.as_mut()), engines.of, source, export)?;
    let base_query = projected
        .as_ref()
        .unwrap_or(export)
        .resolve_query(config_dir, params)?;
    let st = crate::sql::dialect::SqlEngine::try_from(source.source_type)?;

    admit_partition_column(src.as_mut(), source.source_type, export, col, &base_query)?;
    let bounds = fetch_value_span(src.as_mut(), export, col, &base_query, st)?;
    let has_nulls = src
        .query_scalar(&crate::sql::null_count_sql(st, &base_query, col))?
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0)
        > 0;

    let children = build_partition_children(export, col, bounds, has_nulls)?;
    if children.is_empty() {
        log::warn!(
            "export '{}': partition_by '{}' found no rows (no value span, no NULLs) — nothing to export",
            export.name,
            col
        );
    } else {
        log::info!(
            "export '{}': partition_by '{}' expanded into {} partition(s)",
            export.name,
            col,
            children.len()
        );
        out.extend(children);
    }
    Ok(())
}

/// Refuse a `partition_by` column the server does not compare with a day, on an engine that has such a type.
fn admit_partition_column(
    src: &mut dyn crate::source::Source,
    source: crate::config::SourceType,
    export: &ExportConfig,
    col: &str,
    base_query: &crate::sql::Statement,
) -> Result<()> {
    use crate::config::capability::EngineCapabilities as _;
    if source.keyset_rules().unordered_keys.is_empty() {
        return Ok(());
    }
    let declared = crate::types::parse_column_overrides(&export.columns, &export.name)?;
    let mappings = src.catalog().type_mappings(base_query, &declared)?;
    match mappings.iter().find(|m| m.column_name == col) {
        Some(mapping) => crate::pipeline::job::settle::refuse_day_split(
            &export.name,
            source,
            "partition_by",
            mapping,
        ),
        None => Ok(()),
    }
}

/// Fetch the `[min, max]` day span of the partition column over `base_query`, or `None` when there are no non-NULL rows.
fn fetch_value_span(
    src: &mut dyn crate::source::Source,
    export: &ExportConfig,
    col: &str,
    base_query: &Statement,
    st: crate::sql::dialect::SqlEngine,
) -> Result<Option<(chrono::NaiveDate, chrono::NaiveDate)>> {
    if seeded!("partition-by-sees-no-rows", true, false) {
        return Ok(None);
    }
    if seeded!("partition-by-span-is-the-epoch", true, false) {
        return Ok(Some(Default::default()));
    }
    let min_raw = src.query_scalar(&aggregate_sql(st, KeyEnd::Min, col, base_query))?;
    let max_raw = src.query_scalar(&aggregate_sql(st, KeyEnd::Max, col, base_query))?;
    let (Some(min_s), Some(max_s)) = (min_raw.as_deref(), max_raw.as_deref()) else {
        return Ok(None);
    };
    let parse = |raw: &str, which: &str| day_bound(&export.name, col, which, raw);
    Ok(Some((parse(min_s, "min")?, parse(max_s, "max")?)))
}

/// Pure: build the concrete per-bucket child exports from an already-fetched value span and NULL flag.
fn build_partition_children(
    parent: &ExportConfig,
    col: &str,
    bounds: Option<(chrono::NaiveDate, chrono::NaiveDate)>,
    has_nulls: bool,
) -> Result<Vec<ExportConfig>> {
    let mut children = Vec::new();
    if let Some((min_day, max_day)) = bounds {
        for range in partition::generate_ranges(min_day, max_day, parent.partition_granularity)? {
            children.push(make_child(
                parent,
                col,
                &range.label_value,
                &range.label_value,
                Some(range.bounds()),
            ));
        }
    }
    if has_nulls {
        children.push(make_child(
            parent,
            col,
            HIVE_NULL_PARTITION,
            partition::NULL_BUCKET_LABEL,
            None,
        ));
    }
    Ok(children)
}

/// The child of `parent` that runs under the stored name `name`, without the day bounds of its bucket; `None` when no partition of it bears that name.
pub(crate) fn child_named(parent: &ExportConfig, name: &str) -> Option<ExportConfig> {
    let col = parent.partition_by.as_deref()?;
    let label = crate::config::unit_name::partition_label(&parent.name, name)?;
    let path_value = match label {
        partition::NULL_BUCKET_LABEL => HIVE_NULL_PARTITION,
        value => value,
    };
    Some(make_child(parent, col, path_value, label, None))
}

/// Build one concrete child export for a single bucket.
fn make_child(
    parent: &ExportConfig,
    col: &str,
    path_value: &str,
    name_value: &str,
    range: Option<(chrono::NaiveDate, chrono::NaiveDate)>,
) -> ExportConfig {
    let mut child = parent.clone();
    child.partition_by = None;
    child.name = format!("{}__{}", parent.name, name_value);
    child.partition_window = Some(crate::config::PartitionSynth {
        parent: parent.name.clone(),
        column: col.to_string(),
        range,
    });
    let segment = format!("{col}={path_value}");
    child.destination =
        placeholder::expand_destination_partition(parent.destination.clone(), &segment);
    child
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType, ExportConfig, PartitionGranularity};
    use crate::pipeline::partition_expand::{
        admit_partition_column, any_partitioned, build_partition_children, child_named,
        expand_partitioned_exports, fetch_value_span, make_child,
    };
    use crate::plan::partition::HIVE_NULL_PARTITION;
    use std::path::Path;

    /// A partition column of a type that sorts by more than its value is refused where the engine has one; the other engines are not asked.
    #[test]
    fn a_partition_column_no_day_bounds_is_refused() {
        use crate::config::SourceType::{Mssql, Postgres};
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        for (source, native, asked, refused) in [
            (Mssql, "ssvariant", 1, true),
            (Mssql, "datetime2", 1, false),
            (Postgres, "timestamp", 0, false),
        ] {
            let column = SourceColumn::simple("created_at", native, false);
            let mapping = TypeMapping::from_source(&column, RivetType::String);
            let mut src = ScriptedSource::over(ScriptedCatalog::default().mapping(vec![mapping]));
            let export = part_export(true);
            let asked_of = crate::sql::Statement::in_test("q");
            let got = admit_partition_column(&mut src, source, &export, "created_at", &asked_of);
            assert_eq!(src.catalog.seen_queries.len(), asked, "{native}");
            if refused {
                let err = got.unwrap_err();
                crate::error::assert_coded(&err, "RIVET_CONFIG_MODE_SETTING_INVALID", 1);
                assert!(
                    err.to_string().contains("partition_by `created_at`"),
                    "{err}"
                );
            } else {
                got.unwrap();
            }
        }
    }

    /// The span of a partition column is its two days as read; no row has none, and a bound that is no day is refused by its code.
    #[test]
    fn the_span_of_a_partition_column_is_its_two_days_as_read() {
        use crate::source::catalog::scripted::ScriptedSource;
        let span = |low: Option<&'static str>, high: Option<&'static str>| {
            let mut left = vec![high, low];
            let mut src = ScriptedSource::default()
                .scalar_with(move |_| Ok(left.pop().expect("two reads").map(str::to_owned)));
            let asked_of = crate::sql::Statement::in_test("SELECT * FROM events");
            fetch_value_span(
                &mut src,
                &part_export(true),
                "created_at",
                &asked_of,
                crate::sql::dialect::SqlEngine::Postgres,
            )
        };
        assert_eq!(
            span(Some("2024-01-02"), Some("2024-12-05 10:00:00")).unwrap(),
            Some((day("2024-01-02"), day("2024-12-05")))
        );
        assert_eq!(span(None, None).unwrap(), None);
        let err = span(Some("2024-01-02"), Some("2024-12-5")).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_PROBE_UNREADABLE", 5);
        assert!(err.to_string().contains("max(created_at)"), "{err}");
    }

    fn part_export(token_in_path: bool) -> ExportConfig {
        let mut e = ExportConfig {
            name: "events".into(),
            query: Some("SELECT * FROM events".into()),
            ..base_export()
        };
        e.partition_by = Some("created_at".into());
        e.partition_granularity = PartitionGranularity::Day;
        e.destination = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(if token_in_path {
                "./out/events/{partition}".into()
            } else {
                "./out/events".into()
            }),
            ..Default::default()
        };
        e
    }

    fn base_export() -> ExportConfig {
        serde_yaml_ng::from_str(
            "name: x\nquery: \"SELECT 1\"\nformat: parquet\ndestination:\n  type: local\n  path: /tmp\n",
        )
        .expect("parse base ExportConfig")
    }

    /// A partitioned export whose span cannot be probed fails the run, never vanishes from it.
    #[test]
    fn an_unreachable_source_fails_the_expansion_instead_of_dropping_the_export() {
        let parent = part_export(true);
        let source = crate::plan::test_support::test_plan().source;
        let dir = tempfile::tempdir().unwrap();
        let r = expand_partitioned_exports(
            crate::pipeline::TEST_ENGINES,
            &[&parent],
            &source,
            dir.path(),
            None,
        );
        assert!(r.is_err(), "nothing listens on 127.0.0.1:9999: {r:?}");
    }

    /// A stored partition name gives back the export that ran under it.
    #[test]
    fn a_stored_name_gives_back_the_partition_that_ran_under_it() {
        let parent = part_export(true);
        let day = Some((day("2023-01-03"), day("2023-01-03")));
        for ran in build_partition_children(&parent, "created_at", day, true).unwrap() {
            let found = child_named(&parent, &ran.name).unwrap();
            assert_eq!(found.name, ran.name);
            assert_eq!(found.destination.path, ran.destination.path);
        }
        for name in ["events", "events__x", "other__2023-01-03"] {
            assert!(child_named(&parent, name).is_none(), "{name}");
        }
    }

    #[test]
    fn make_child_resolves_segment_and_detaches() {
        let parent = part_export(true);
        let child = make_child(
            &parent,
            "created_at",
            "2023-01-03",
            "2023-01-03",
            Some((day("2023-01-03"), day("2023-01-04"))),
        );
        assert_eq!(child.name, "events__2023-01-03");
        assert!(child.partition_by.is_none());
        assert_eq!(child.query, parent.query, "the base query form is kept");
        assert_eq!(
            child.partition_window.as_ref().and_then(|w| w.range),
            Some((day("2023-01-03"), day("2023-01-04")))
        );
        assert_eq!(
            child.destination.path.as_deref(),
            Some("./out/events/created_at=2023-01-03")
        );
    }

    #[test]
    fn a_table_partition_child_plans_its_bucket_over_the_table() {
        let cfg = crate::config::Config::from_yaml(
            r#"
source:
  type: postgres
  url: "postgresql://localhost/test"
exports:
  - name: events
    table: events
    mode: full
    partition_by: created_at
    format: parquet
    columns:
      "events.amount": "decimal(38,2)"
    destination:
      type: local
      path: "./out/events/{partition}"
"#,
        )
        .expect("config");
        let parent = &cfg.exports[0];
        let children = build_partition_children(
            parent,
            "created_at",
            Some((day("2023-01-03"), day("2023-01-03"))),
            true,
        )
        .unwrap();
        let plan = |c: &ExportConfig| {
            crate::plan::build_plan(
                crate::pipeline::TEST_ENGINES.of,
                &cfg,
                c,
                Path::new("."),
                None,
            )
            .expect("plan")
        };
        let day_plan = plan(&children[0]);
        assert_eq!(
            day_plan.base_query,
            "SELECT * FROM (SELECT * FROM events) AS _rivet_part \
             WHERE \"created_at\" >= '2023-01-03' AND \"created_at\" < '2023-01-04'"
        );
        assert_eq!(day_plan.source_table.as_deref(), Some("events"));
        assert_eq!(
            day_plan.catalog_query.as_deref(),
            Some("SELECT * FROM events"),
            "catalog hints resolve from the base the bucket wraps"
        );
        assert!(
            day_plan.column_overrides.contains_key("amount"),
            "a qualified override narrows to the child's table: {:?}",
            day_plan.column_overrides
        );
        let null_plan = plan(&children[1]);
        assert!(
            null_plan
                .base_query
                .ends_with("WHERE \"created_at\" IS NULL"),
            "{}",
            null_plan.base_query
        );
    }

    #[test]
    fn make_child_null_bucket_uses_hive_default() {
        let parent = part_export(true);
        let child = make_child(&parent, "created_at", HIVE_NULL_PARTITION, "null", None);
        assert_eq!(child.name, "events__null");
        assert_eq!(
            child.destination.path.as_deref(),
            Some("./out/events/created_at=__HIVE_DEFAULT_PARTITION__")
        );
    }

    #[test]
    fn any_partitioned_detects() {
        let p = part_export(true);
        let np = base_export();
        assert!(any_partitioned(&[&p]));
        assert!(!any_partitioned(&[&np]));
    }

    fn day(s: &str) -> chrono::NaiveDate {
        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    fn child_names(children: &[ExportConfig]) -> Vec<String> {
        children.iter().map(|c| c.name.clone()).collect()
    }

    #[test]
    fn children_one_per_day_plus_null_bucket() {
        let parent = part_export(true);
        let children = build_partition_children(
            &parent,
            "created_at",
            Some((day("2023-01-01"), day("2023-01-03"))),
            true,
        )
        .unwrap();
        assert_eq!(
            child_names(&children),
            [
                "events__2023-01-01",
                "events__2023-01-02",
                "events__2023-01-03",
                "events__null",
            ]
        );
        assert_eq!(
            children.last().unwrap().destination.path.as_deref(),
            Some("./out/events/created_at=__HIVE_DEFAULT_PARTITION__")
        );
    }

    #[test]
    fn children_no_null_bucket_when_no_nulls() {
        let parent = part_export(true);
        let children = build_partition_children(
            &parent,
            "created_at",
            Some((day("2023-01-01"), day("2023-01-02"))),
            false,
        )
        .unwrap();
        assert_eq!(
            child_names(&children),
            ["events__2023-01-01", "events__2023-01-02"]
        );
    }

    #[test]
    fn children_only_null_bucket_when_no_value_span() {
        let parent = part_export(true);
        let children = build_partition_children(&parent, "created_at", None, true).unwrap();
        assert_eq!(child_names(&children), ["events__null"]);
    }

    #[test]
    fn children_empty_when_no_rows_at_all() {
        let parent = part_export(true);
        let children = build_partition_children(&parent, "created_at", None, false).unwrap();
        assert!(children.is_empty());
    }
}
