//! What the source says of the columns a run opens with, and the refusals that follow from it.

use crate::error::Result;
use crate::pipeline::job::meta_conn::MetaConn;
use crate::pipeline::open_columns::{opened_with, read_tells_types};
use crate::pipeline::schema_drift;
use crate::pipeline::summary::RunSummary;
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::state::StateStore;

/// The resolved strategy's `(label, key column)` — the column the run pages by.
pub(crate) fn strategy_key_column(plan: &ResolvedRunPlan) -> Option<(&'static str, &str)> {
    if let ExtractionStrategy::Keyset(k) = &plan.strategy {
        Some(("keyset", &k.key_column))
    } else if let ExtractionStrategy::Chunked(c) = &plan.strategy {
        Some(("chunked", &c.column))
    } else if let ExtractionStrategy::Incremental(i) = &plan.strategy {
        Some(("incremental", &i.primary_column))
    } else {
        None
    }
}

/// A compact JSON descriptor of the resolved strategy's KEY.
pub(super) fn key_descriptor_json(
    plan: &ResolvedRunPlan,
    key_native_type: Option<&str>,
) -> Option<String> {
    let (strategy, key) = strategy_key_column(plan)?;
    let mut obj = serde_json::Map::new();
    obj.insert("strategy".to_string(), serde_json::json!(strategy));
    obj.insert("key".to_string(), serde_json::json!(key));
    if let Some(t) = key_native_type {
        obj.insert("db_type".to_string(), serde_json::json!(t));
        if t.to_ascii_lowercase().contains("unsigned") {
            obj.insert("unsigned".to_string(), serde_json::json!(true));
        }
    }
    Some(serde_json::Value::Object(obj).to_string())
}

/// Capture failure-forensics context at run OPEN, best-effort; a failed column probe is returned coded as `rivet check` codes it.
pub(super) fn capture_open_forensics(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    summary: &mut RunSummary,
    want_key: bool,
    meta: &mut MetaConn<'_>,
) -> Option<anyhow::Error> {
    let sessions = meta.sessions();
    let Some(src) = meta.get() else {
        log::debug!(target: "rivet_pipeline::pipeline::job",
            "open-forensics: no source connection for '{}'",
            plan.export_name
        );
        return meta.open_failure();
    };
    summary.server_context_json = sessions.server_context(src);
    if want_key && let Some(relation) = plan.source_table.as_deref() {
        summary.open_primary_key = crate::source::catalog::primary_key_of(
            src.catalog(),
            &plan.export_name,
            crate::sql::TableName::written(relation),
        );
    }
    if read_tells_types(plan) {
        return None;
    }
    match crate::plan::type_probe::probe_mappings(
        src,
        crate::plan::type_probe::ReadAs::by(plan),
        plan.typed_query(),
        &plan.column_overrides,
    ) {
        Ok(mut mappings) => {
            schema_drift::recall_windowed_probe(src, state, plan, &mut mappings);
            if want_key {
                summary.open_finer_than_microsecond =
                    crate::plan::type_probe::finer_than_microsecond_of(
                        src,
                        plan.source_table.as_deref(),
                        plan.typed_query(),
                        &plan.export_name,
                    );
            }
            opened_with(plan, state, summary, mappings);
            None
        }
        Err(e) => Some(open_probe_failure(plan, e)),
    }
}

/// A failed open column probe, logged and coded as `rivet check` codes its cause.
pub(crate) fn open_probe_failure(plan: &ResolvedRunPlan, e: anyhow::Error) -> anyhow::Error {
    log::debug!(target: "rivet_pipeline::pipeline::job",
        "open-forensics: type_mappings failed for '{}': {e}",
        plan.export_name
    );
    crate::source::code_read_failure(crate::source::code_a_missing_relation(
        e,
        &plan.export_name,
        plan.source_table.as_deref(),
        Some(&plan.base_query),
    ))
}

/// The run's column plan.
pub(crate) fn plan_open_columns(
    plan: &ResolvedRunPlan,
    open: &mut Option<Vec<crate::types::TypeMapping>>,
    strict: bool,
    unresolved: Option<anyhow::Error>,
) -> Result<()> {
    let subject = format!("export '{}'", plan.export_name);
    match open.as_ref() {
        Some(m) => {
            if seeded!("override-case-miss-passes-the-open", false, true) {
                let keys: Vec<String> = plan.column_overrides.keys().cloned().collect();
                let names: Vec<&str> = m.iter().map(|m| m.column_name.as_str()).collect();
                crate::types::refuse_override_case_miss(&keys, &names)?;
                let own = own_override_keys(plan);
                crate::types::refuse_override_of_no_column(&own, &[("", names)])?;
            }
            let planned = crate::types::plan_columns(
                m.clone(),
                &crate::types::policy::TypePolicy::from_strict(strict),
                &subject,
            )?;
            if seeded!("check-run-refusal-split", false, true) {
                crate::format::refuse_unwritable_columns(
                    plan.format,
                    planned
                        .iter()
                        .filter_map(|m| Some((m.column_name.as_str(), m.arrow_type.as_ref()?))),
                )?;
            }
            if !seeded!("check-skips-declared-columns", true, false) {
                refuse_absent_declared_columns(plan, &planned)?;
            }
            *open = Some(planned);
        }
        None if strict => {
            if let Some(cause) = seeded!("strict-hides-why-types-are-unread", None, unresolved) {
                return Err(cause);
            }
            crate::rivet_bail!(
                crate::error::codes::TYPE_UNSAFE_MAPPING,
                "{subject}: strict mode: the column types could not be resolved at run start, so \
                 the type policy cannot be checked (run `rivet check --type-report` to see why)"
            )
        }
        None => {}
    }
    Ok(())
}

/// The `columns:` keys `plan` answers for itself: none of a stream's baseline leg, whose keys are judged over every captured table.
pub(crate) fn own_override_keys(plan: &ResolvedRunPlan) -> Vec<String> {
    let is_leg = crate::manifest::snapshot_family(&plan.export_name) != plan.export_name;
    let keys = plan.column_overrides.keys().filter(|_| !is_leg);
    keys.cloned().collect()
}

/// The refusal the sink gives over the export's columns: a `row_hash` or `quality` rule on a column it does not deliver, or a source column named like one rivet adds.
fn refuse_absent_declared_columns(
    plan: &ResolvedRunPlan,
    planned: &[crate::types::TypeMapping],
) -> Result<()> {
    use arrow::datatypes::{DataType, Field, Schema};
    let fields: Vec<Field> = planned
        .iter()
        .map(|m| {
            let t = m.arrow_type.clone().unwrap_or(DataType::Null);
            Field::new(&m.column_name, t, true)
        })
        .collect();
    let schema = std::sync::Arc::new(Schema::new(fields));
    crate::enrich::enrich_schema(&schema, &plan.meta_columns)?;
    crate::quality::QualityTracker::new(plan.quality.clone()).resolve_columns(&schema)
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::meta_conn::MetaConn;
    use crate::pipeline::job::open_columns_check::{
        capture_open_forensics, key_descriptor_json, plan_open_columns, strategy_key_column,
    };
    use crate::pipeline::job::test_support::{
        chunked_plan_with_quality, meta_holding, scripted, unreachable_source,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::plan::ExtractionStrategy;
    use crate::state::StateStore;

    /// The run's plan refuses a Lossy column only under --strict.
    #[test]
    fn plan_open_columns_refuses_only_under_strict() {
        use crate::plan::test_support::test_plan;
        use crate::types::{RivetType, SourceColumn, TypeFidelity, TypeMapping};
        let lossy = || {
            let mut m = TypeMapping::from_source(
                &SourceColumn::simple("ts", "timestamp(9)", true),
                RivetType::String,
            );
            m.fidelity = TypeFidelity::Lossy;
            Some(vec![m])
        };
        let plan = test_plan();
        let mut open = lossy();
        assert!(plan_open_columns(&plan, &mut open, false, None).is_ok());
        assert_eq!(open.as_ref().map(Vec::len), Some(1), "warn keeps the plan");
        let err = plan_open_columns(&plan, &mut lossy(), true, None).unwrap_err();
        assert!(format!("{err:#}").contains("ts"), "{err:#}");
        assert!(plan_open_columns(&plan, &mut None, false, None).is_ok());
        let err = plan_open_columns(&plan, &mut None, true, None).unwrap_err();
        assert!(
            format!("{err:#}").contains("could not be resolved"),
            "{err:#}"
        );
    }

    /// The open probe of a run that could not connect returns the cause of it.
    #[test]
    fn the_open_probe_without_a_connection_returns_the_cause() {
        let plan = crate::plan::test_support::test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::stub_for_testing("run-open", "orders");
        let mut meta = MetaConn::open(crate::pipeline::test_assembly(), &plan.source);
        let refused = crate::pipeline::test_sessions()
            .open(&plan.source)
            .map(drop)
            .unwrap_err();
        let cause = capture_open_forensics(&plan, &state, &mut summary, false, &mut meta);
        assert_eq!(
            cause.map(|e| format!("{e:#}")),
            Some(format!("{refused:#}"))
        );
    }

    /// Strict with no resolved column types stops with the cause the probe met, not a type verdict.
    #[test]
    fn strict_with_unresolved_types_stops_with_the_cause_the_probe_met() {
        let plan = crate::plan::test_support::test_plan();
        let cause = crate::error::coded(
            crate::error::codes::SOURCE_QUERY_FAILED,
            "password rejected",
        );
        let err = plan_open_columns(&plan, &mut None, true, Some(cause)).unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_SOURCE_QUERY_FAILED")
        );
        let cause = crate::error::coded(crate::error::codes::SOURCE_QUERY_FAILED, "unused");
        assert!(plan_open_columns(&plan, &mut None, false, Some(cause)).is_ok());
    }

    /// An override key that differs from its column in case alone stops the plan before any read, and so does a key of no column; the exact key passes.
    #[test]
    fn plan_open_columns_refuses_an_override_key_in_another_case() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let open = |key: &str| {
            let mut plan = crate::plan::test_support::test_plan();
            plan.column_overrides = [(key.to_string(), RivetType::Int64)].into_iter().collect();
            let column = SourceColumn::simple("amount", "bigint", true);
            let mut columns = Some(vec![TypeMapping::from_source(&column, RivetType::Int64)]);
            plan_open_columns(&plan, &mut columns, false, None)
        };
        let err = open("Amount").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_COLUMN_OVERRIDE_CASE")
        );
        let err = open("nope").unwrap_err();
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN")
        );
        assert!(format!("{err:#}").contains("It reads: amount."), "{err:#}");
        assert!(open("amount").is_ok());
    }

    /// A column the export's format cannot write stops the plan before any read, under warn and strict alike.
    #[test]
    fn plan_open_columns_refuses_a_column_the_format_cannot_write() {
        use crate::config::FormatType;
        use crate::plan::test_support::test_plan;
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let wide = || {
            Some(vec![TypeMapping::from_source(
                &SourceColumn::simple("n", "text[][]", true),
                RivetType::List {
                    inner: Box::new(RivetType::List {
                        inner: Box::new(RivetType::String),
                    }),
                },
            )])
        };
        let mut csv = test_plan();
        csv.format = FormatType::Csv;
        let parquet = test_plan();
        for strict in [false, true] {
            let err = plan_open_columns(&csv, &mut wide(), strict, None).unwrap_err();
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED")
            );
            assert!(plan_open_columns(&parquet, &mut wide(), strict, None).is_ok());
        }
    }

    /// Each keyed strategy is named with the column it pages by.
    #[test]
    fn the_key_descriptor_names_the_column_each_strategy_pages_by() {
        use crate::config::IncrementalCursorMode;
        use crate::plan::IncrementalCursorPlan;
        let mut plan = chunked_plan_with_quality(None);
        assert_eq!(strategy_key_column(&plan), Some(("chunked", "id")));
        plan.strategy = ExtractionStrategy::Keyset(crate::plan::KeysetPlan {
            key_column: "order_no".into(),
            chunk_size: 10,
            checkpoint: false,
            incremental: false,
            parallel: 1,
            key_rest: Vec::new(),
        });
        assert_eq!(strategy_key_column(&plan), Some(("keyset", "order_no")));
        plan.strategy = ExtractionStrategy::Incremental(IncrementalCursorPlan {
            primary_column: "updated_at".into(),
            fallback_column: None,
            mode: IncrementalCursorMode::SingleColumn,
            settle: None,
        });
        assert_eq!(
            strategy_key_column(&plan),
            Some(("incremental", "updated_at"))
        );
        let described: serde_json::Value =
            serde_json::from_str(&key_descriptor_json(&plan, None).unwrap()).unwrap();
        assert_eq!(
            described,
            serde_json::json!({ "strategy": "incremental", "key": "updated_at" })
        );
        plan.strategy = ExtractionStrategy::Snapshot;
        assert_eq!(strategy_key_column(&plan), None);
        assert_eq!(key_descriptor_json(&plan, Some("bigint")), None);
    }

    /// The open probe records the key column's own native type, the server context, the mappings.
    #[test]
    fn the_open_probe_records_the_key_columns_own_native_type() {
        use crate::types::{RivetType, SourceColumn, TypeMapping};
        let mapping = |name: &str, native: &str, rivet_type: RivetType| {
            TypeMapping::from_source(&SourceColumn::simple(name, native, false), rivet_type)
        };
        let probed = |want_key: bool| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source = unreachable_source();
            plan.source_table = Some("public.orders".into());
            let scripted = scripted(
                Ok(None),
                vec![
                    mapping("payload", "text", RivetType::String),
                    mapping("id", "bigint unsigned", RivetType::Int64),
                ],
            );
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-open", "orders");
            let mut meta = meta_holding(&plan.source, scripted);
            capture_open_forensics(&plan, &state, &mut summary, want_key, &mut meta);
            let stored: Vec<String> = state
                .schemas()
                .get_stored_schema("orders")
                .unwrap()
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.name)
                .collect();
            (summary, stored)
        };
        let (summary, stored) = probed(true);
        assert_eq!(summary.key_native_type.as_deref(), Some("bigint unsigned"));
        assert_eq!(
            summary.server_context_json.as_deref(),
            Some(r#"{"engine":"scripted"}"#)
        );
        assert_eq!(summary.open_mappings.as_ref().map(Vec::len), Some(2));
        assert_eq!(
            summary.open_primary_key,
            Some(vec!["pk_of_public.orders".to_string()])
        );
        assert_eq!(stored, ["payload", "id"]);
        assert_eq!(probed(false).0.open_primary_key, None);
    }

    fn finer_source() -> crate::source::catalog::scripted::ScriptedSource {
        use crate::source::catalog::scripted::*;
        ScriptedSource::over(
            ScriptedCatalog::default()
                .finer_columns(&["BY_CATALOG"])
                .finer_in_query(&["BY_QUERY"]),
        )
        .exports_nothing()
    }

    /// The open probe reads the sub-microsecond columns from the catalog for a table export and from the query's description for a query export, only when the load wants the key.
    #[test]
    fn the_open_probe_reads_the_finer_columns_of_a_table_and_of_a_query() {
        let finer = |source_table: Option<&str>, want_key: bool| {
            let mut plan = chunked_plan_with_quality(None);
            plan.source = unreachable_source();
            plan.source_table = source_table.map(str::to_string);
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::stub_for_testing("run-open", "orders");
            let mut meta = MetaConn {
                assembly: crate::pipeline::test_assembly(),
                cfg: &plan.source,
                src: Some(Box::new(finer_source())),
                failed: None,
            };
            capture_open_forensics(&plan, &state, &mut summary, want_key, &mut meta);
            summary.open_finer_than_microsecond
        };
        assert_eq!(finer(Some("public.orders"), true), ["BY_CATALOG"]);
        assert_eq!(finer(None, true), ["BY_QUERY"]);
        assert_eq!(finer(None, false), Vec::<String>::new());
        assert_eq!(finer(Some("public.orders"), false), Vec::<String>::new());
    }
}
