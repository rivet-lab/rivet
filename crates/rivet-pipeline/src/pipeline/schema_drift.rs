//! Schema-drift detection + baseline persistence.

use crate::config::SchemaDriftPolicy;
use crate::error::Result;
use crate::journal::RunEvent;
use crate::plan::ResolvedRunPlan;
use crate::state::{
    PendingBaselines, SchemaChange, SchemaColumn, StateStore, schema_change_between,
};

use crate::pipeline::summary::RunSummary;

/// Adapter — single mode: columns from the sink's resolved (data-derived) schema.
pub(super) fn check_from_sink_schema(
    state: &StateStore,
    export_name: &str,
    sink_schema: &arrow::datatypes::Schema,
    policy: SchemaDriftPolicy,
    summary: &mut RunSummary,
) -> Result<()> {
    let columns = crate::state::arrow_schema_to_columns(sink_schema);
    if columns.is_empty() {
        summary.schema_changed.get_or_insert(false);
        return Ok(());
    }
    check_and_persist(state, export_name, &columns, policy, summary)
}

/// Adapter — chunked mode: columns from a scan-free `type_mappings` probe, run **pre-chunk** so `on_schema_drift.
pub(super) fn check_from_type_mappings(
    src: &mut dyn crate::source::Source,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    summary: &mut RunSummary,
) -> Result<()> {
    if seeded!("chunked-drift-gate-skipped", true, false) {
        summary.schema_changed.get_or_insert(false);
        return Ok(());
    }
    src.limit_statements(plan.tuning.probe_limits())?;
    let mappings = match src
        .catalog()
        .type_mappings(plan.typed_query(), &plan.column_overrides)
    {
        Ok(m) => m,
        Err(e) => {
            log::warn!(
                "export '{}': could not resolve schema for drift check (skipping): {e:#}",
                plan.export_name
            );
            summary.schema_changed.get_or_insert(false);
            return Ok(());
        }
    };
    let fields: Vec<arrow::datatypes::Field> = mappings
        .iter()
        .filter_map(crate::types::build_arrow_field)
        .collect();
    if fields.is_empty() {
        summary.schema_changed.get_or_insert(false);
        return Ok(());
    }
    let columns = crate::state::arrow_schema_to_columns(&arrow::datatypes::Schema::new(fields));
    check_and_persist(
        state,
        &plan.export_name,
        &columns,
        plan.schema_drift_policy,
        summary,
    )
}

/// The refusal `on_schema_drift: fail` gives over the columns an export opens on, asked by `run`, `check`, `doctor` and `plan` before a row is read; nothing is held as a new baseline.
pub(super) fn refuse_open_drift(
    state: &StateStore,
    plan: &ResolvedRunPlan,
    mappings: &[crate::types::TypeMapping],
    summary: &mut RunSummary,
) -> Result<()> {
    if plan.schema_drift_policy != SchemaDriftPolicy::Fail
        || seeded!("open-drift-not-refused", true, false)
    {
        return Ok(());
    }
    judge_mappings(
        state,
        &plan.export_name,
        (mappings, BaselineOf::by(plan)),
        SchemaDriftPolicy::Fail,
        &mut baselines_of(plan),
        summary,
    )
}

/// The schema baselines of the source `plan` reads and the destination it delivers to.
pub(super) fn baselines_of(plan: &ResolvedRunPlan) -> PendingBaselines {
    let written = plan.destination_written.clone();
    PendingBaselines::of(
        &plan.source.state_key(),
        &written.unwrap_or_else(|| plan.destination.uri()),
    )
}

/// Adapter — CDC: one captured table's probed `mappings`, recorded as `columns` under `key`, judged before any change is read; what is said of it names `stream`.
pub(super) fn check_from_cdc_mappings(
    state: &StateStore,
    (key, stream): (&str, &str),
    mappings: &[crate::types::TypeMapping],
    columns: &[SchemaColumn],
    policy: SchemaDriftPolicy,
    pending: &mut PendingBaselines,
) -> Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    migrate_baseline(state, pending, key, mappings, BaselineOf::Stream);
    judge(
        state,
        pending,
        (key, stream),
        columns,
        policy,
        &mut RunSummary::default(),
    )?;
    let beside_type = |held: &[SchemaColumn]| -> Vec<_> {
        held.iter()
            .map(|c| (c.fill.clone(), c.mark.clone()))
            .collect()
    };
    if let Some(held) = pending.effective(state, key)?
        && beside_type(&held) != beside_type(columns)
    {
        pending.set(key, columns.to_vec());
    }
    Ok(())
}

/// Judge the probed columns of `key` over its baseline, migrated first.
fn judge_mappings(
    state: &StateStore,
    key: &str,
    (mappings, of): (&[crate::types::TypeMapping], BaselineOf),
    policy: SchemaDriftPolicy,
    pending: &mut PendingBaselines,
    summary: &mut RunSummary,
) -> Result<()> {
    let columns = delivered_columns(mappings);
    if columns.is_empty() {
        return Ok(());
    }
    migrate_baseline(state, pending, key, mappings, of);
    judge(state, pending, (key, key), &columns, policy, summary)
}

/// The columns of `mappings` that reach a part, as a baseline records them.
pub(super) fn delivered_columns(mappings: &[crate::types::TypeMapping]) -> Vec<SchemaColumn> {
    let fields: Vec<arrow::datatypes::Field> = mappings
        .iter()
        .filter_map(crate::types::build_arrow_field)
        .collect();
    crate::state::arrow_schema_to_columns(&arrow::datatypes::Schema::new(fields))
}

/// What a baseline was recorded from, and so what an earlier rivet left wrong in it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum BaselineOf {
    /// A change stream: it omitted an unbuildable column, so one it never recorded may be adopted.
    Stream,
    /// The rows a batch run wrote.
    Written,
    /// The column probe of a chunked or windowed run, whose types may be those an earlier probe guessed.
    Probed,
}

impl BaselineOf {
    /// The baseline of the batch run of `plan`.
    pub(super) fn by(plan: &ResolvedRunPlan) -> Self {
        match plan.strategy {
            _ if plan.catalog_query.is_some() => Self::Probed,
            crate::plan::ExtractionStrategy::Chunked(_) => Self::Probed,
            crate::plan::ExtractionStrategy::Snapshot
            | crate::plan::ExtractionStrategy::Incremental(_)
            | crate::plan::ExtractionStrategy::Keyset(_)
            | crate::plan::ExtractionStrategy::TimeWindow { .. } => Self::Written,
        }
    }
}

/// Name in `mappings` the types an earlier rivet's probe of the wrapped query stored for a windowed `plan`, so that its baseline is not read as a change; a baseline the last delivery had holds no such type.
pub(super) fn recall_windowed_probe(
    src: &mut dyn crate::source::Source,
    state: &StateStore,
    plan: &ResolvedRunPlan,
    mappings: &mut [crate::types::TypeMapping],
) {
    if plan.catalog_query.is_none() || seeded!("windowed-probe-not-recalled", true, false) {
        return;
    }
    let stored = match baselines_of(plan).effective(state, &plan.export_name) {
        Ok(Some(stored)) if holds_another_type(&stored, mappings) => stored,
        _ => return,
    };
    let guesses = if last_delivered(state, plan, &stored) {
        Vec::new()
    } else {
        src.catalog()
            .type_mappings(&plan.base_query, &plan.column_overrides)
            .unwrap_or_default()
    };
    for m in mappings {
        let held = stored.iter().find(|c| c.name == m.column_name);
        m.once_probed_as = guesses
            .iter()
            .filter(|g| g.column_name == m.column_name)
            .flat_map(|g| [&g.arrow_type, &g.once_probed_as])
            .flatten()
            .find(|t| held.is_some_and(|c| c.data_type == format!("{t:?}")))
            .cloned();
    }
}

/// Whether a column of `mappings` has another type in the baseline `stored`.
fn holds_another_type(stored: &[SchemaColumn], mappings: &[crate::types::TypeMapping]) -> bool {
    delivered_columns(mappings).iter().any(|now| {
        let held = stored.iter().find(|c| c.name == now.name);
        held.is_some_and(|c| c.data_type != now.data_type)
    })
}

/// Whether the newest successful run of `plan` delivered the columns `stored`, so that they are no probe's guess.
fn last_delivered(state: &StateStore, plan: &ResolvedRunPlan, stored: &[SchemaColumn]) -> bool {
    let source = plan.source.state_key();
    let scope = crate::state::RunScope::new(&plan.export_name, &source);
    let delivered = state.metrics().last_delivered_schema(scope).ok().flatten();
    delivered == Some(crate::state::schema_fingerprint(stored))
}

/// Hold the baseline of `key` with every column now delivered as server text rewritten, so no run reads that as drift.
pub(super) fn migrate_baseline(
    state: &StateStore,
    pending: &mut PendingBaselines,
    key: &str,
    mappings: &[crate::types::TypeMapping],
    of: BaselineOf,
) {
    if seeded!("upgrade-baseline-not-migrated", true, false) {
        return;
    }
    match pending.effective(state, key) {
        Ok(Some(stored)) => {
            if let Some(migrated) = migrate_upgrade_labels(&stored, mappings, of) {
                pending.relabel(key, migrated);
            }
        }
        Ok(None) => {}
        Err(e) => log::warn!("schema drift: could not read the baseline of '{key}': {e:#}"),
    }
}

/// True when `new` differs from its baseline entry only because rivet now labels it as text: absent, the old Arrow type, or the native name a run that refused it recorded; a stored type already equal to the labelled one is never a migration.
pub(super) fn is_upgrade_label_migration(
    old: Option<&SchemaColumn>,
    new: &crate::types::TypeMapping,
) -> bool {
    use crate::types::{Delivery, TextForm, build_arrow_field, rivet_type_to_arrow};
    let labelled = build_arrow_field(new).map(|f| format!("{:?}", f.data_type()));
    let already_labelled = old.is_some_and(|c| Some(&c.data_type) == labelled.as_ref());
    if already_labelled && seeded!("schema-drift-label-migration-repeats", false, true) {
        return false;
    }
    match new.delivery {
        Delivery::Text(TextForm::ServerText) => {
            old.map(|c| c.data_type.clone())
                == rivet_type_to_arrow(&new.rivet_type).map(|dt| format!("{dt:?}"))
                || old.is_some_and(|c| c.data_type == new.source_native_type)
        }
        Delivery::Text(TextForm::HexWkb) => old.map_or_else(
            || seeded!("cdc-spatial-new-column-adopted", true, false),
            |c| c.data_type == REFUSED_SPATIAL_BASELINE,
        ),
        Delivery::Native | Delivery::Text(_) => false,
    }
}

/// Whether `stored` is the type an earlier rivet's probe guessed for `m`, and not the one it has.
fn was_probed_as(m: &crate::types::TypeMapping, stored: &str) -> bool {
    let named = |t: &Option<arrow::datatypes::DataType>| t.as_ref().map(|t| format!("{t:?}"));
    named(&m.once_probed_as).as_deref() == Some(stored) && m.once_probed_as != m.arrow_type
}

/// The label a run that refused a MySQL spatial column recorded: the native name of a wire type rivet did not map.
const REFUSED_SPATIAL_BASELINE: &str = "unknown";

/// The baseline with every upgrade-label migration applied (one info line each), or `None` when nothing moved.
fn migrate_upgrade_labels(
    stored: &[SchemaColumn],
    mappings: &[crate::types::TypeMapping],
    of: BaselineOf,
) -> Option<Vec<SchemaColumn>> {
    let mut out = stored.to_vec();
    let mut moved = false;
    for m in mappings {
        let held = out.iter_mut().find(|c| c.name == m.column_name);
        if held.is_none()
            && of != BaselineOf::Stream
            && seeded!("batch-absent-column-adopted", false, true)
        {
            continue;
        }
        let guessed = of == BaselineOf::Probed
            && held
                .as_deref()
                .is_some_and(|c| was_probed_as(m, &c.data_type))
            && seeded!("guessed-probe-type-read-as-drift", false, true);
        if !guessed && !is_upgrade_label_migration(held.as_deref(), m) {
            continue;
        }
        let Some(field) = crate::types::build_arrow_field(m) else {
            continue;
        };
        let col = SchemaColumn {
            name: m.column_name.clone(),
            data_type: format!("{:?}", field.data_type()),
            fill: held.as_ref().and_then(|held| held.fill.clone()),
            mark: held.as_ref().and_then(|held| held.mark.clone()),
        };
        log::info!(
            "schema drift: column '{}' ({}) is now delivered as {}; the baseline \
             did not record it that way, so it is updated without reporting drift",
            m.column_name,
            m.source_native_type,
            match m.delivery {
                crate::types::Delivery::Text(form) => form.label(),
                crate::types::Delivery::Native => "native",
            }
        );
        match held {
            Some(held) => *held = col,
            None => out.push(col),
        }
        moved = true;
    }
    moved.then_some(out)
}

/// Deep core (private): judge `columns` for `export_name` and hold any new baseline in the summary, stored only when the run ends clean.
fn check_and_persist(
    state: &StateStore,
    export_name: &str,
    columns: &[SchemaColumn],
    policy: SchemaDriftPolicy,
    summary: &mut RunSummary,
) -> Result<()> {
    let mut pending = std::mem::take(&mut summary.pending_baselines);
    let key = (export_name, export_name);
    let verdict = judge(state, &mut pending, key, columns, policy, summary);
    summary.pending_baselines = pending;
    verdict
}

/// Judge `columns` and hold the new baseline in `pending`, stored only when the run ends clean.
fn judge(
    state: &StateStore,
    pending: &mut PendingBaselines,
    key: (&str, &str),
    columns: &[SchemaColumn],
    policy: SchemaDriftPolicy,
    summary: &mut RunSummary,
) -> Result<()> {
    let verdict = hold_or_refuse(state, pending, key, columns, policy, summary);
    if seeded!("schema-baseline-before-refusal", true, false) {
        pending.commit(state);
    }
    verdict
}

/// The lines that name what a schema change added, removed and retyped.
fn drift_lines(change: &SchemaChange) -> Vec<String> {
    let mut lines = Vec::new();
    if !change.added.is_empty() {
        lines.push(format!("  added: {}", change.added.join(", ")));
    }
    if !change.removed.is_empty() {
        lines.push(format!("  removed: {}", change.removed.join(", ")));
    }
    for (col, old, new) in &change.type_changed {
        lines.push(format!("  type changed: {col} ({old} → {new})"));
    }
    lines
}

/// Detect drift of `columns` against the baseline of `key` and act per `policy`, saying so of `export_name`.
fn hold_or_refuse(
    state: &StateStore,
    pending: &mut PendingBaselines,
    (key, export_name): (&str, &str),
    columns: &[SchemaColumn],
    policy: SchemaDriftPolicy,
    summary: &mut RunSummary,
) -> Result<()> {
    let stored = match pending.effective(state, key) {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            pending.set(key, columns.to_vec());
            summary.schema_changed = Some(false);
            return Ok(());
        }
        Err(e)
            if policy == SchemaDriftPolicy::Fail
                && seeded!("unread-baseline-passes-the-fail-policy", false, true) =>
        {
            return Err(e.context(format!(
                "export '{export_name}': the columns of its last run could not be read, so \
                 `on_schema_drift: fail` has nothing to compare with"
            )));
        }
        Err(e) => {
            log::warn!("schema tracking error: {e:#}");
            summary.schema_changed.get_or_insert(false);
            return Ok(());
        }
    };
    let Some(change) = schema_change_between(&stored, columns) else {
        summary.schema_changed = Some(false);
        return Ok(());
    };
    summary.schema_changed = Some(true);
    summary.journal.record(RunEvent::SchemaChanged {
        added: change.added.clone(),
        removed: change.removed.clone(),
        type_changed: change.type_changed.clone(),
    });
    match policy {
        SchemaDriftPolicy::Continue => pending.set(key, columns.to_vec()),
        SchemaDriftPolicy::Warn => {
            log::warn!("export '{export_name}': schema changed!");
            for line in drift_lines(&change) {
                log::warn!("{line}");
            }
            pending.set(key, columns.to_vec());
        }
        SchemaDriftPolicy::Fail => {
            log::error!(
                "export '{export_name}': schema drift detected — aborting (on_schema_drift: fail)"
            );
            for line in drift_lines(&change) {
                log::error!("{line}");
            }
            return Err(crate::error::coded(
                crate::error::codes::RUN_SCHEMA_DRIFT,
                format!(
                    "schema drift detected for export '{export_name}': \
                 {} column(s) added, {} removed, {} retyped — \
                 set `on_schema_drift: warn` to accept, or fix the schema mismatch",
                    change.added.len(),
                    change.removed.len(),
                    change.type_changed.len()
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::config::SchemaDriftPolicy;
    use crate::pipeline::schema_drift::baselines_of;
    use crate::pipeline::schema_drift::{
        BaselineOf, check_and_persist, check_from_cdc_mappings, check_from_sink_schema,
        check_from_type_mappings, delivered_columns, drift_lines, holds_another_type,
        is_upgrade_label_migration, judge_mappings, migrate_baseline, migrate_upgrade_labels,
        recall_windowed_probe, refuse_open_drift,
    };
    use crate::pipeline::summary::RunSummary;
    use crate::plan::ResolvedRunPlan;
    use crate::state::{PendingBaselines, SchemaChange, SchemaColumn, StateStore};

    fn col(name: &str, ty: &str) -> SchemaColumn {
        SchemaColumn {
            name: name.into(),
            data_type: ty.into(),
            fill: None,
            mark: None,
        }
    }
    fn summary() -> RunSummary {
        RunSummary::stub_for_testing("run-1", "orders")
    }

    /// A plan's columns are stored under its source and destination, and another destination has a key of its own.
    #[test]
    fn a_plans_baselines_are_of_its_source_and_destination() {
        let mut plan = crate::plan::test_support::test_plan();
        plan.destination_written = Some("s3://b/{date}/".into());
        let source = plan.source.state_key();
        let key = |plan: &ResolvedRunPlan| baselines_of(plan).stored_key("e");
        assert_eq!(key(&plan), format!("e#at {source} s3://b/{{date}}/"));
        plan.destination_written = None;
        let uri = plan.destination.uri();
        assert_eq!(key(&plan), format!("e#at {source} {uri}"));
    }

    fn mapping(name: &str, native: &str, t: crate::types::RivetType) -> crate::types::TypeMapping {
        crate::types::TypeMapping::from_source(
            &crate::types::SourceColumn::simple(name, native, true),
            t,
        )
    }

    fn server_text(
        name: &str,
        native: &str,
        t: crate::types::RivetType,
    ) -> crate::types::TypeMapping {
        mapping(name, native, t).with_text(crate::types::TextForm::ServerText)
    }

    fn bare_numeric() -> crate::types::RivetType {
        crate::types::RivetType::Unsupported {
            native_type: "numeric".into(),
            reason: "no precision".into(),
        }
    }

    fn array_of(inner: crate::types::RivetType) -> crate::types::RivetType {
        crate::types::RivetType::List {
            inner: Box::new(inner),
        }
    }

    /// Under `fail` a baseline that cannot be read is refused by its own code; the other policies log it and go on.
    #[test]
    fn an_unread_baseline_is_refused_under_fail_alone() {
        let st = StateStore::open_in_memory().unwrap();
        st.schemas()
            .store_schema("k", &[col("id", "Int64")])
            .unwrap();
        st.exec_for_test("UPDATE export_schema SET columns_json = '{broken'");
        let ask = |policy| {
            let pending = &mut PendingBaselines::default();
            let cols = [mapping("id", "bigint", crate::types::RivetType::Int64)];
            let summary = &mut RunSummary::default();
            judge_mappings(
                &st,
                "k",
                (&cols, BaselineOf::Written),
                policy,
                pending,
                summary,
            )
        };
        assert!(ask(SchemaDriftPolicy::Warn).is_ok());
        assert!(ask(SchemaDriftPolicy::Continue).is_ok());
        let refused = ask(SchemaDriftPolicy::Fail).unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_STATE_RECORD_UNREADABLE", 1);
    }

    /// The open check compares under `fail` alone, holds no baseline, and marks the summary it is given.
    #[test]
    fn the_open_check_refuses_a_changed_table_under_fail_alone() {
        let st = StateStore::open_in_memory().unwrap();
        let mut plan = crate::plan::test_support::test_plan();
        st.schemas()
            .store_schema(&plan.export_name, &[col("id", "Int64")])
            .unwrap();
        let same = [mapping("id", "bigint", crate::types::RivetType::Int64)];
        let added = [
            same[0].clone(),
            mapping("x", "bigint", crate::types::RivetType::Int64),
        ];
        let mut ask = |policy, mappings: &[crate::types::TypeMapping]| {
            plan.schema_drift_policy = policy;
            let mut run = summary();
            let said = refuse_open_drift(&st, &plan, mappings, &mut run);
            (said, run.schema_changed)
        };
        assert!(ask(SchemaDriftPolicy::Warn, &added).0.is_ok());
        assert!(ask(SchemaDriftPolicy::Fail, &same).0.is_ok());
        let (said, changed) = ask(SchemaDriftPolicy::Fail, &added);
        crate::error::assert_coded(&said.unwrap_err(), "RIVET_RUN_SCHEMA_DRIFT", 4);
        assert_eq!(changed, Some(true));
        let stored = st
            .schemas()
            .get_stored_schema(&plan.export_name)
            .unwrap()
            .unwrap();
        assert_eq!(stored, vec![col("id", "Int64")]);
    }

    /// A type an earlier probe guessed is taken as the baseline of a chunked export alone, and only when it is that guess.
    #[test]
    fn a_guessed_type_is_no_drift_for_a_probed_baseline_alone() {
        let decimal = |scale| crate::types::RivetType::Decimal {
            precision: 38,
            scale,
        };
        let mut c = mapping("c", "numericn", decimal(3));
        c.once_probed_as = crate::types::rivet_type_to_arrow(&decimal(0));
        let cols = [c];
        let after = |stored: &str, of| {
            migrate_upgrade_labels(&[col("c", stored)], &cols, of).map(|m| m[0].data_type.clone())
        };
        let (guess, real) = ("Decimal128(38, 0)", "Decimal128(38, 3)");
        assert_eq!(after(guess, BaselineOf::Probed).as_deref(), Some(real));
        assert_eq!(after(guess, BaselineOf::Written), None);
        assert_eq!(after(real, BaselineOf::Probed), None);
        assert_eq!(after("Decimal128(38, 2)", BaselineOf::Probed), None);
    }

    /// Over the baseline an earlier probe of the wrapped query left, a windowed plan reads no drift unless the last delivery had those columns; a column retyped since is refused.
    #[test]
    fn a_windowed_probe_is_recalled_unless_the_last_delivery_had_its_columns() {
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        use crate::types::{RivetType, rivet_type_to_arrow};
        let decimal = |precision, scale| RivetType::Decimal { precision, scale };
        let typed = || {
            let mut typed = mapping("c", "numeric", decimal(10, 2));
            typed.once_probed_as = rivet_type_to_arrow(&RivetType::String);
            vec![typed]
        };
        let mut plan = crate::plan::test_support::test_plan();
        plan.schema_drift_policy = SchemaDriftPolicy::Fail;
        plan.base_query = crate::sql::Statement::in_test("wrapped");
        let judged = |plan: &ResolvedRunPlan, stored: &str, delivered: Option<&str>| {
            let st = StateStore::open_in_memory().unwrap();
            st.schemas()
                .store_schema("orders", &[col("c", stored)])
                .unwrap();
            st.metrics()
                .record_metric_full(&crate::state::MetricRow {
                    export_name: "orders".into(),
                    run_id: "r0".into(),
                    status: delivered.map_or("failed", |_| "success").into(),
                    total_rows: 1,
                    schema_fingerprint: delivered
                        .map(|t| crate::state::schema_fingerprint(&[col("c", t)])),
                    ..Default::default()
                })
                .unwrap();
            let guess = move |query: &str, _: &crate::types::ColumnOverrides| {
                assert_eq!(query, "wrapped");
                let mut guessed = mapping("c", "numeric", RivetType::String);
                guessed.once_probed_as = rivet_type_to_arrow(&decimal(38, 0));
                Ok(vec![guessed])
            };
            let mut src = ScriptedSource::over(ScriptedCatalog::default().mapping_with(guess));
            let mut mappings = typed();
            recall_windowed_probe(&mut src, &st, plan, &mut mappings);
            let asked = src.catalog.seen_queries.len();
            let said = refuse_open_drift(&st, plan, &mappings, &mut summary());
            (said.is_ok(), asked)
        };
        let (guess, real) = ("Utf8", "Decimal128(10, 2)");
        assert_eq!(judged(&plan, guess, None), (false, 0), "no window");
        plan.catalog_query = Some(crate::sql::Statement::in_test("SELECT * FROM t"));
        assert_eq!(judged(&plan, guess, None), (true, 1));
        assert_eq!(judged(&plan, guess, Some(real)), (true, 1));
        assert_eq!(judged(&plan, guess, Some(guess)), (false, 0));
        assert_eq!(judged(&plan, "Decimal128(38, 0)", None), (true, 1));
        assert_eq!(judged(&plan, real, None), (true, 0));
        assert_eq!(judged(&plan, "Decimal128(12, 4)", None), (false, 1));
    }

    /// Only a type that differs asks what a baseline was recorded from: a catalog number, a fill or another column does not.
    #[test]
    fn a_numbered_baseline_of_the_same_types_is_no_guess() {
        let now = [mapping("c", "bigint", crate::types::RivetType::Int64)];
        let marked = |name: &str, data_type: &str| SchemaColumn {
            mark: Some(crate::state::CatalogMark::numbered(1)),
            ..col(name, data_type)
        };
        for (stored, other) in [
            (marked("c", "Int64"), false),
            (marked("gone", "Utf8"), false),
            (marked("c", "Utf8"), true),
            (col("c", "Utf8"), true),
        ] {
            assert_eq!(
                holds_another_type(std::slice::from_ref(&stored), &now),
                other,
                "{stored:?}"
            );
        }
    }

    /// The baseline a refused run left, taken by `migrate_baseline` under `fail`; a typed column and a genuinely retyped one are not.
    #[test]
    fn a_baseline_a_refused_run_left_is_migrated_for_every_batch_mode_too() {
        let st = StateStore::open_in_memory().unwrap();
        st.schemas()
            .store_schema(
                "k",
                &[
                    col("id", "Int64"),
                    col("n", "numeric"),
                    col("a", "_numeric"),
                    col("v", "Decimal128(10, 2)"),
                ],
            )
            .unwrap();
        let cols = vec![
            mapping("id", "bigint", crate::types::RivetType::Int64),
            server_text("n", "numeric", bare_numeric()),
            server_text("a", "_numeric", array_of(bare_numeric())),
            mapping(
                "v",
                "numeric(10,2)",
                crate::types::RivetType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
        ];
        let mut pending = PendingBaselines::default();
        migrate_baseline(&st, &mut pending, "k", &cols, BaselineOf::Written);
        assert_eq!(
            st.schemas().get_stored_schema("k").unwrap().unwrap().len(),
            4,
            "the migration is held, not stored"
        );
        pending.commit(&st);
        let stored = st.schemas().get_stored_schema("k").unwrap().unwrap();
        assert_eq!(
            stored,
            vec![
                col("id", "Int64"),
                col("n", "Utf8"),
                col("a", "Utf8"),
                col("v", "Decimal128(10, 2)")
            ]
        );
        let again = st.schemas().get_stored_schema("k").unwrap();
        let mut second = PendingBaselines::default();
        migrate_baseline(&st, &mut second, "k", &cols, BaselineOf::Written);
        second.commit(&st);
        assert_eq!(
            st.schemas().get_stored_schema("k").unwrap(),
            again,
            "idempotent"
        );
    }

    /// A column the batch baseline never recorded is drift, not a label migration; a CDC baseline adopts only a server-text one.
    #[test]
    fn a_column_absent_from_a_batch_baseline_is_left_to_the_drift_check() {
        let cols = vec![
            mapping("id", "bigint", crate::types::RivetType::Int64),
            server_text(
                "x",
                "inet",
                crate::types::RivetType::Unsupported {
                    native_type: "inet".into(),
                    reason: "no arrow type".into(),
                },
            ),
            server_text("n", "numeric", bare_numeric()),
            mapping(
                "g",
                "geometry",
                crate::types::RivetType::Unsupported {
                    native_type: "geometry".into(),
                    reason: "spatial".into(),
                },
            )
            .with_text(crate::types::TextForm::HexWkb),
        ];
        let batch = StateStore::open_in_memory().unwrap();
        batch
            .schemas()
            .store_schema("k", &[col("id", "Int64")])
            .unwrap();
        let mut held = PendingBaselines::default();
        migrate_baseline(&batch, &mut held, "k", &cols, BaselineOf::Written);
        held.commit(&batch);
        assert_eq!(
            batch.schemas().get_stored_schema("k").unwrap().unwrap(),
            vec![col("id", "Int64")]
        );
        let cdc = StateStore::open_in_memory().unwrap();
        cdc.schemas()
            .store_schema("k", &[col("id", "Int64")])
            .unwrap();
        let mut held = PendingBaselines::default();
        migrate_baseline(&cdc, &mut held, "k", &cols, BaselineOf::Stream);
        held.commit(&cdc);
        assert_eq!(
            cdc.schemas().get_stored_schema("k").unwrap().unwrap(),
            vec![col("id", "Int64"), col("x", "Utf8"), col("n", "Utf8")],
            "a spatial column absent from a CDC baseline is a new column, left to the drift check"
        );
    }

    fn date_list() -> crate::types::RivetType {
        crate::types::RivetType::List {
            inner: Box::new(crate::types::RivetType::Date),
        }
    }

    /// The label migration covers exactly what 0.30.0 recorded for an unbuildable column, nothing else.
    #[test]
    fn upgrade_label_migration_matches_only_what_the_old_baseline_recorded() {
        let n = server_text("n", "numeric", bare_numeric());
        assert!(
            is_upgrade_label_migration(None, &n),
            "0.30.0 recorded nothing"
        );
        assert!(!is_upgrade_label_migration(Some(&col("n", "Utf8")), &n));
        assert!(!is_upgrade_label_migration(Some(&col("n", "Int64")), &n));

        let d = server_text("d", "date[]", date_list());
        let old_list = format!(
            "{:?}",
            crate::types::rivet_type_to_arrow(&date_list()).unwrap()
        );
        assert_eq!(
            old_list, "List(Field { data_type: Date32, nullable: true })",
            "what 0.30.0 stored, measured with its release binary"
        );
        assert!(is_upgrade_label_migration(Some(&col("d", &old_list)), &d));
        assert!(
            !is_upgrade_label_migration(None, &d),
            "a List column was recorded"
        );

        assert!(
            is_upgrade_label_migration(Some(&col("n", "numeric")), &n),
            "a refused run recorded the native name"
        );
        let na = server_text("a", "_numeric", array_of(bare_numeric()));
        assert!(is_upgrade_label_migration(Some(&col("a", "_numeric")), &na));
        assert!(!is_upgrade_label_migration(Some(&col("a", "numeric")), &na));
        let still = mapping("n", "numeric", bare_numeric());
        assert!(
            !is_upgrade_label_migration(Some(&col("n", "numeric")), &still),
            "a column that is still not delivered as server text is not migrated"
        );

        let native = mapping("v", "bigint", crate::types::RivetType::Int64);
        assert!(
            !is_upgrade_label_migration(None, &native),
            "a new native column drifts"
        );
        let text = mapping("s", "text", crate::types::RivetType::String);
        assert!(!is_upgrade_label_migration(None, &text));
    }

    /// A String column delivered as server text over a baseline that already holds `Utf8` is no migration: every run is silent and the baseline does not move.
    #[test]
    fn a_string_server_text_column_is_migrated_once_and_silent_after() {
        let v = server_text("v", "ssvariant", crate::types::RivetType::String);
        assert!(
            !is_upgrade_label_migration(Some(&col("v", "Utf8")), &v),
            "a stored Utf8 already equals the labelled type"
        );
        assert!(
            is_upgrade_label_migration(Some(&col("v", "ssvariant")), &v),
            "the native name a refused run recorded is migrated"
        );
        let cols = vec![mapping("id", "int", crate::types::RivetType::Int32), v];
        let refused = vec![col("id", "Int32"), col("v", "ssvariant")];
        let first = migrate_upgrade_labels(&refused, &cols, BaselineOf::Stream)
            .expect("the first run migrates the refused baseline");
        assert_eq!(first, vec![col("id", "Int32"), col("v", "Utf8")]);
        for absent in [BaselineOf::Stream, BaselineOf::Written] {
            assert_eq!(
                migrate_upgrade_labels(&first, &cols, absent),
                None,
                "the second run reports nothing and rewrites nothing"
            );
        }
    }

    /// A spatial column delivered as hex WKB takes the `unknown` baseline a refused run recorded, and nothing else typed.
    #[test]
    fn a_hex_wkb_column_migrates_over_the_baseline_a_refused_run_recorded() {
        let g = mapping(
            "g",
            "geometry",
            crate::types::RivetType::Unsupported {
                native_type: "geometry".into(),
                reason: "spatial".into(),
            },
        )
        .with_text(crate::types::TextForm::HexWkb);
        assert!(is_upgrade_label_migration(Some(&col("g", "unknown")), &g));
        assert!(!is_upgrade_label_migration(None, &g));
        assert!(!is_upgrade_label_migration(Some(&col("g", "Utf8")), &g));
        assert!(!is_upgrade_label_migration(Some(&col("g", "Binary")), &g));
        assert!(!is_upgrade_label_migration(Some(&col("g", "Int64")), &g));

        let st = StateStore::open_in_memory().unwrap();
        st.schemas()
            .store_schema("k", &[col("id", "Int32"), col("g", "unknown")])
            .unwrap();
        let both = [mapping("id", "int", crate::types::RivetType::Int32), g];
        let mut pending = PendingBaselines::default();
        check_from_cdc_mappings(
            &st,
            ("k", "e/t"),
            &both,
            &delivered_columns(&both),
            SchemaDriftPolicy::Fail,
            &mut pending,
        )
        .expect("the refused baseline is not drift");
        pending.commit(&st);
        let stored = st.schemas().get_stored_schema("k").unwrap().unwrap();
        assert_eq!(stored[1].data_type, "Utf8");
        let mut pending = PendingBaselines::default();
        check_from_cdc_mappings(
            &st,
            ("k", "e/t"),
            &both,
            &delivered_columns(&both),
            SchemaDriftPolicy::Fail,
            &mut pending,
        )
        .expect("a second run stays clean");
        pending.commit(&st);

        let fresh = StateStore::open_in_memory().unwrap();
        fresh
            .schemas()
            .store_schema("k", &[col("id", "Int32")])
            .unwrap();
        let err = check_from_cdc_mappings(
            &fresh,
            ("k", "e/t"),
            &both,
            &delivered_columns(&both),
            SchemaDriftPolicy::Fail,
            &mut PendingBaselines::default(),
        )
        .expect_err("a new spatial column on a CDC stream is drift under fail");
        assert!(format!("{err:#}").contains("1 column(s) added"), "{err:#}");
    }

    /// The value a column's earlier rows hold is stored with it, though the columns are the ones held; nothing is stored again once it is there.
    #[test]
    fn a_value_found_for_a_known_column_is_stored_with_it() {
        let st = StateStore::open_in_memory().unwrap();
        let id = [mapping("id", "int", crate::types::RivetType::Int32)];
        st.schemas()
            .store_schema("k", &delivered_columns(&id))
            .unwrap();
        let mut filled = delivered_columns(&id);
        filled[0].fill = Some(serde_json::json!({"Int": 7}));
        for stores in [true, false] {
            let mut pending = PendingBaselines::default();
            check_from_cdc_mappings(
                &st,
                ("k", "e/t"),
                &id,
                &filled,
                SchemaDriftPolicy::Fail,
                &mut pending,
            )
            .unwrap();
            assert_eq!(!pending.is_empty(), stores);
            pending.commit(&st);
            assert_eq!(
                st.schemas().get_stored_schema("k").unwrap().unwrap(),
                filled
            );
        }
    }

    /// Under `fail`, a 0.30.0 baseline takes the server-text column silently; a genuinely new column still fails.
    #[test]
    fn cdc_gate_migrates_an_old_baseline_silently_and_still_fails_a_new_column() {
        let st = StateStore::open_in_memory().unwrap();
        let old_list = format!(
            "{:?}",
            crate::types::rivet_type_to_arrow(&date_list()).unwrap()
        );
        st.schemas()
            .store_schema("k", &[col("id", "Int64"), col("d", &old_list)])
            .unwrap();
        let mut cols = vec![
            mapping("id", "bigint", crate::types::RivetType::Int64),
            server_text("n", "numeric", bare_numeric()),
            server_text("d", "date[]", date_list()),
        ];
        let mut pending = PendingBaselines::default();
        check_from_cdc_mappings(
            &st,
            ("k", "e/t"),
            &cols,
            &delivered_columns(&cols),
            SchemaDriftPolicy::Fail,
            &mut pending,
        )
        .unwrap();
        pending.commit(&st);
        let stored = st.schemas().get_stored_schema("k").unwrap().unwrap();
        assert!(stored.contains(&col("n", "Utf8")), "{stored:?}");
        assert!(stored.contains(&col("d", "Utf8")), "{stored:?}");

        cols.push(mapping("extra", "bigint", crate::types::RivetType::Int64));
        let err = check_from_cdc_mappings(
            &st,
            ("k", "e/t"),
            &cols,
            &delivered_columns(&cols),
            SchemaDriftPolicy::Fail,
            &mut pending,
        )
        .expect_err("a genuinely new column still drifts");
        assert!(
            format!("{err:#}").contains("schema drift detected for export 'e/t':"),
            "{err:#}"
        );
    }

    #[test]
    fn the_drift_lines_name_each_kind_of_change_that_happened_and_no_other() {
        let change = |added: &[&str], removed: &[&str], retyped: bool| SchemaChange {
            added: added.iter().map(|s| s.to_string()).collect(),
            removed: removed.iter().map(|s| s.to_string()).collect(),
            type_changed: if retyped {
                vec![("v".into(), "Int64".into(), "Utf8".into())]
            } else {
                Vec::new()
            },
        };
        assert!(drift_lines(&change(&[], &[], false)).is_empty());
        assert_eq!(
            drift_lines(&change(&["a", "b"], &[], false)),
            vec!["  added: a, b"]
        );
        assert_eq!(
            drift_lines(&change(&[], &["c"], false)),
            vec!["  removed: c"]
        );
        assert_eq!(
            drift_lines(&change(&["a"], &["c"], true)),
            vec![
                "  added: a",
                "  removed: c",
                "  type changed: v (Int64 → Utf8)"
            ]
        );
    }

    fn ends_clean(st: &StateStore, s: &mut RunSummary) {
        s.pending_baselines.commit(st);
    }

    #[test]
    fn first_run_establishes_baseline_no_drift() {
        let st = StateStore::open_in_memory().unwrap();
        let mut s = summary();
        let cols = vec![col("id", "Int64"), col("name", "Utf8")];
        check_and_persist(&st, "orders", &cols, SchemaDriftPolicy::Fail, &mut s).unwrap();
        assert_eq!(s.schema_changed, Some(false));
        assert!(!s.pending_baselines.is_empty(), "the baseline is held");
        assert_eq!(
            st.schemas().get_stored_schema("orders").unwrap(),
            None,
            "a first baseline is held until the run ends clean"
        );
        ends_clean(&st, &mut s);
        assert_eq!(
            st.schemas().get_stored_schema("orders").unwrap(),
            Some(cols)
        );
    }

    #[test]
    fn drift_under_fail_returns_err_and_flags_change() {
        let st = StateStore::open_in_memory().unwrap();
        let v1 = vec![col("id", "Int64")];
        let mut s1 = summary();
        check_and_persist(&st, "orders", &v1, SchemaDriftPolicy::Fail, &mut s1).unwrap();
        ends_clean(&st, &mut s1);
        let v2 = vec![col("id", "Int64"), col("email", "Utf8")];
        let mut s2 = summary();
        let err = check_and_persist(&st, "orders", &v2, SchemaDriftPolicy::Fail, &mut s2)
            .expect_err("fail policy must abort on drift");
        assert!(
            format!("{err:#}").contains("schema drift detected"),
            "{err:#}"
        );
        assert_eq!(s2.schema_changed, Some(true));
        assert!(s2.pending_baselines.is_empty(), "a refusal holds nothing");
    }

    #[test]
    fn drift_under_warn_stores_new_baseline_and_continues() {
        let st = StateStore::open_in_memory().unwrap();
        let v1 = vec![col("id", "Int64")];
        let mut s1 = summary();
        check_and_persist(&st, "orders", &v1, SchemaDriftPolicy::Warn, &mut s1).unwrap();
        ends_clean(&st, &mut s1);
        let v2 = vec![col("id", "Int64"), col("email", "Utf8")];
        let mut s2 = summary();
        check_and_persist(&st, "orders", &v2, SchemaDriftPolicy::Warn, &mut s2).unwrap();
        assert_eq!(s2.schema_changed, Some(true));
        ends_clean(&st, &mut s2);
        let mut s3 = summary();
        check_and_persist(&st, "orders", &v2, SchemaDriftPolicy::Warn, &mut s3).unwrap();
        assert_eq!(s3.schema_changed, Some(false));
    }

    /// A run that is refused after the check leaves the stored baseline as it found it, whatever the policy.
    #[test]
    fn a_run_that_never_ends_clean_leaves_the_stored_baseline_untouched() {
        let v1 = vec![col("id", "Int64"), col("v", "Int64")];
        let v2 = vec![col("id", "Int64"), col("v", "Int64"), col("w", "Int64")];
        for policy in [SchemaDriftPolicy::Warn, SchemaDriftPolicy::Continue] {
            let st = StateStore::open_in_memory().unwrap();
            st.schemas().store_schema("orders", &v1).unwrap();
            let mut s = summary();
            check_and_persist(&st, "orders", &v2, policy, &mut s).unwrap();
            assert_eq!(s.schema_changed, Some(true));
            assert_eq!(
                st.schemas().get_stored_schema("orders").unwrap().unwrap(),
                v1
            );
            let mut retry = summary();
            check_and_persist(&st, "orders", &v2, policy, &mut retry).unwrap();
            assert_eq!(
                retry.schema_changed,
                Some(true),
                "the retry of a refused run reports the same drift again"
            );
        }
    }

    /// Within one run a second check judges against the baseline the first one held, as it did when the first stored it.
    #[test]
    fn a_second_check_in_the_run_judges_against_the_baseline_the_first_held() {
        let st = StateStore::open_in_memory().unwrap();
        st.schemas()
            .store_schema("k", &[col("id", "Int64")])
            .unwrap();
        let v2 = vec![col("id", "Int64"), col("w", "Int64")];
        let mut s = summary();
        check_and_persist(&st, "k", &v2, SchemaDriftPolicy::Warn, &mut s).unwrap();
        assert_eq!(s.schema_changed, Some(true));
        check_and_persist(&st, "k", &v2, SchemaDriftPolicy::Warn, &mut s).unwrap();
        assert_eq!(s.schema_changed, Some(false));
        let v3 = vec![col("id", "Int64"), col("w", "Utf8")];
        assert!(check_and_persist(&st, "k", &v3, SchemaDriftPolicy::Fail, &mut s).is_err());
        assert_eq!(
            s.pending_baselines.effective(&st, "k").unwrap().unwrap(),
            v2,
            "a refusal does not move what the run holds"
        );
    }

    /// A zero-row run must not DESTROY the baseline.
    #[test]
    fn a_zero_row_run_neither_wipes_the_baseline_nor_invents_drift() {
        use arrow::datatypes::{DataType, Field, Schema};
        let st = StateStore::open_in_memory().unwrap();
        let real = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, true),
        ]);
        let mut first = summary();
        check_from_sink_schema(&st, "orders", &real, SchemaDriftPolicy::Warn, &mut first).unwrap();
        ends_clean(&st, &mut first);

        let empty = Schema::empty();
        let mut s_empty = summary();
        check_from_sink_schema(&st, "orders", &empty, SchemaDriftPolicy::Warn, &mut s_empty)
            .unwrap();
        assert_eq!(
            s_empty.schema_changed,
            Some(false),
            "an empty schema is the absence of evidence, not drift"
        );
        assert_eq!(
            st.schemas()
                .get_stored_schema("orders")
                .unwrap()
                .map(|c| c.len()),
            Some(2),
            "the zero-row run must not overwrite the baseline with []"
        );

        let mut s_next = summary();
        check_from_sink_schema(&st, "orders", &real, SchemaDriftPolicy::Warn, &mut s_next).unwrap();
        assert_eq!(
            s_next.schema_changed,
            Some(false),
            "the baseline survived, so the next real run is drift-free"
        );
    }

    /// The same shape under `fail`: a scheduled run with nothing to export must not ABORT the export.
    #[test]
    fn a_zero_row_run_does_not_abort_under_on_schema_drift_fail() {
        use arrow::datatypes::{DataType, Field, Schema};
        let st = StateStore::open_in_memory().unwrap();
        let real = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let mut first = summary();
        check_from_sink_schema(&st, "orders", &real, SchemaDriftPolicy::Fail, &mut first).unwrap();
        ends_clean(&st, &mut first);

        let empty = Schema::empty();
        let mut s = summary();
        check_from_sink_schema(&st, "orders", &empty, SchemaDriftPolicy::Fail, &mut s)
            .expect("a run with no rows is not schema drift and must not abort");
        assert_eq!(s.schema_changed, Some(false));
    }

    /// The chunked gate reads the catalog's mappings and refuses a retyped column under `fail`; a stored baseline equal to the read passes.
    #[test]
    fn the_chunked_gate_judges_the_catalog_mappings_against_the_stored_baseline() {
        use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        let mut plan = crate::plan::test_support::test_plan();
        plan.schema_drift_policy = SchemaDriftPolicy::Fail;
        let st = StateStore::open_in_memory().unwrap();
        st.schemas()
            .store_schema("orders", &[col("id", "Int64")])
            .unwrap();

        let retyped = vec![mapping("id", "text", crate::types::RivetType::String)];
        let mut src = ScriptedSource::over(ScriptedCatalog::default().mapping(retyped));
        let mut s = summary();
        let err = check_from_type_mappings(&mut src, &st, &plan, &mut s)
            .expect_err("a column retyped since the baseline aborts under fail");
        crate::error::assert_coded(&err, "RIVET_RUN_SCHEMA_DRIFT", 4);
        assert_eq!(src.catalog.seen_queries, vec![plan.base_query.to_string()]);
        assert_eq!(src.seen_limits, Some(plan.tuning.limits()));

        let same = vec![mapping("id", "bigint", crate::types::RivetType::Int64)];
        let mut src = ScriptedSource::over(ScriptedCatalog::default().mapping(same));
        let mut s = summary();
        check_from_type_mappings(&mut src, &st, &plan, &mut s)
            .expect("the baseline's own columns are not drift");
        assert_eq!(s.schema_changed, Some(false));
    }
}
