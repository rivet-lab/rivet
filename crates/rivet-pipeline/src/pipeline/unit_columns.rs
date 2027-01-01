//! The columns the units of one run read: every page and chunk tells its own, and the run records what they hold together.

use crate::error::{Result, coded, codes};
use crate::pipeline::{RunSummary, manifest_writer, schema_drift};
use crate::plan::ResolvedRunPlan;
use crate::plan::type_probe::unit_mappings;
use crate::source::Described;
use crate::state::{LoadSpecColumn, StateStore};
use crate::types::TypeMapping;
use crate::types::policy::TypePolicy;

/// A column two units of one run read as types whose values do not read equal.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Retyped {
    column: String,
    types: [String; 2],
}

/// The columns the units read so far, one entry per name in the order they came.
#[derive(Debug, Clone, Default)]
pub(crate) struct UnitColumns {
    read: Vec<TypeMapping>,
    finer: Vec<String>,
    retyped: Vec<Retyped>,
}

/// The type of `m` with the source type behind it.
fn spelled(m: &TypeMapping) -> String {
    format!("{} ({})", m.rivet_type.label(), m.source_native_type)
}

impl UnitColumns {
    /// The columns one unit's read described.
    pub(super) fn of(described: &Described<'_>, plan: &ResolvedRunPlan) -> Result<Self> {
        Ok(Self {
            read: unit_mappings(described, &plan.column_overrides)?,
            finer: described.finer.as_ref().map_or_else(Vec::new, |f| f.all()),
            ..Self::default()
        })
    }

    /// Take in the columns another unit read: a new one is added, and one of two types keeps the type that reads the values of both, or is noted as retyped.
    pub(super) fn merge(&mut self, other: UnitColumns) {
        for new in other.read {
            self.take(new);
        }
        for name in other.finer {
            if !self.finer.contains(&name) {
                self.finer.push(name);
            }
        }
        for clash in other.retyped {
            self.note(clash);
        }
    }

    /// Take in one column.
    fn take(&mut self, new: TypeMapping) {
        let held = self
            .read
            .iter_mut()
            .find(|m| m.column_name == new.column_name);
        let Some(held) = held else {
            self.read.push(new);
            return;
        };
        let [was, now] = [&*held, &new].map(LoadSpecColumn::from_mapping);
        if was.reads_equal_as(&now) {
            *held = new;
        } else if !now.reads_equal_as(&was) {
            let mut types = [spelled(held), spelled(&new)];
            types.sort();
            let column = new.column_name;
            self.note(Retyped { column, types });
        }
    }

    /// Note a retyped column once.
    fn note(&mut self, clash: Retyped) {
        if !self.retyped.contains(&clash) {
            self.retyped.push(clash);
        }
    }

    /// Refuse a run whose units read one column as two types.
    fn refuse_retyped(&self, export: &str) -> Result<()> {
        if self.retyped.is_empty() || seeded!("run-over-a-retyped-column", true, false) {
            return Ok(());
        }
        let told: Vec<String> = self
            .retyped
            .iter()
            .map(|Retyped { column, types }| {
                let [one, other] = types;
                format!("column `{column}` as {one} and as {other}")
            })
            .collect();
        Err(coded(
            codes::RUN_COLUMN_TYPE_CHANGED,
            format!(
                "export '{export}': the source changed while this run read it: parts of the run \
                 hold {}, and one table cannot take the values of both as they are. The run is \
                 recorded failed, so `rivet load` does not read it. Let the change at the source finish, \
                 then run the export again: it reads the rows of this run again, each column under \
                 the type it has then",
                told.join("; ")
            ),
        ))
    }

    /// The columns the record `open` of the run does not hold as its units read them; one it lacks is NULL in the rows read before it came.
    fn beyond(self, open: &[TypeMapping]) -> Vec<TypeMapping> {
        let differs = |m: TypeMapping| {
            let held = open.iter().find(|o| o.column_name == m.column_name);
            let fits = held.is_some_and(|o| {
                LoadSpecColumn::from_mapping(&m).reads_equal_as(&LoadSpecColumn::from_mapping(o))
            });
            let nullable = held.is_none_or(|o| o.nullable);
            (!fits).then_some(TypeMapping { nullable, ..m })
        };
        self.read.into_iter().filter_map(differs).collect()
    }
}

/// Put `columns` into `held`, each in place of the one of its name or at the end.
fn put<T>(held: &mut Vec<T>, columns: Vec<T>, name: impl Fn(&T) -> &str) {
    for column in columns {
        match held.iter_mut().find(|h| name(h) == name(&column)) {
            Some(h) => *h = column,
            None => held.push(column),
        }
    }
}

/// Record what the units read beyond the columns the run opened with, under the type policy and `on_schema_drift`; refuse a column they read as two types.
pub(super) fn record_unit_columns(
    (plan, state): (&ResolvedRunPlan, Option<&StateStore>),
    policy: &TypePolicy,
    units: UnitColumns,
    summary: &mut RunSummary,
) -> Result<()> {
    units.refuse_retyped(&plan.export_name)?;
    let Some(open) = summary.open_mappings.as_mut() else {
        return Ok(());
    };
    let finer = units.finer.clone();
    let later = units.beyond(open);
    if later.is_empty() || seeded!("run-records-the-first-page-only", true, false) {
        return Ok(());
    }
    let subject = format!("export '{}'", plan.export_name);
    let later = crate::types::plan_columns(later, policy, &subject)?;
    let delivered = schema_drift::delivered_columns(&later);
    let named = |name: &String| later.iter().any(|m| m.column_name == *name);
    put(
        &mut summary.open_finer_than_microsecond,
        finer.into_iter().filter(named).collect(),
        |name| name,
    );
    put(open, later, |m| &m.column_name);
    let Some(state) = state else { return Ok(()) };
    let baseline = summary.pending_baselines.in_force(state, &plan.export_name);
    let Some(held) = baseline else {
        return Ok(());
    };
    let mut columns = held.clone();
    put(&mut columns, delivered, |c| &c.name);
    if columns == held {
        return Ok(());
    }
    manifest_writer::record_run_columns_fingerprint(summary, &columns);
    schema_drift::check_and_persist(
        state,
        &plan.export_name,
        &columns,
        plan.schema_drift_policy,
        summary,
    )
}

#[cfg(test)]
mod tests {
    use crate::config::SchemaDriftPolicy;
    use crate::error::{Result, code_of, codes};
    use crate::pipeline::RunSummary;
    use crate::pipeline::unit_columns::{UnitColumns, record_unit_columns};
    use crate::plan::ResolvedRunPlan;
    use crate::plan::test_support::test_plan;
    use crate::source::{Described, Finer};
    use crate::state::StateStore;
    use crate::types::policy::TypePolicy;
    use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};

    /// A column `name` of type `of`, NULL allowed when `nullable`.
    fn column(name: &str, of: RivetType, nullable: bool) -> TypeMapping {
        TypeMapping::from_source(&SourceColumn::simple(name, "native", nullable), of)
    }

    /// What one page that holds `columns` tells, `finer` of them finer than a microsecond.
    fn page(plan: &ResolvedRunPlan, columns: &[TypeMapping], finer: &[&str]) -> UnitColumns {
        let timestamps = finer.iter().map(ToString::to_string).collect();
        let described = Described {
            typed: &|_| Ok(columns.to_vec()),
            finer: Some(Finer {
                timestamps,
                ..Finer::default()
            }),
        };
        UnitColumns::of(&described, plan).unwrap()
    }

    /// The pages of a run joined in the order they came.
    fn joined(pages: Vec<UnitColumns>) -> UnitColumns {
        let mut all = UnitColumns::default();
        for page in pages {
            all.merge(page);
        }
        all
    }

    /// The name, label and nullability of each of `columns`.
    fn shape(columns: &[TypeMapping]) -> Vec<(&str, String, bool)> {
        columns
            .iter()
            .map(|m| (m.column_name.as_str(), m.rivet_type.label(), m.nullable))
            .collect()
    }

    /// A run of `plan` that opened with an `id` and whose pages told `pages`, over a state that holds the baseline of `id` when `known`.
    fn recorded(
        plan: &ResolvedRunPlan,
        policy: &TypePolicy,
        pages: Vec<UnitColumns>,
        known: bool,
    ) -> (Result<()>, RunSummary, StateStore) {
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::new(plan);
        let open = vec![column("id", RivetType::Int32, false)];
        if known {
            let columns = crate::pipeline::schema_drift::delivered_columns(&open);
            state
                .schemas()
                .store_schema(&plan.export_name, &columns)
                .unwrap();
        }
        summary.open_mappings = Some(open);
        let said = record_unit_columns((plan, Some(&state)), policy, joined(pages), &mut summary);
        (said, summary, state)
    }

    /// A column a later page brings and one it reads wider are recorded, NULL allowed, in any order of the pages; a dropped one stays as it was.
    #[test]
    fn the_run_records_the_columns_its_later_pages_read() {
        let plan = test_plan();
        let first = [column("id", RivetType::Int32, false)];
        let nanos = RivetType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: None,
        };
        let later = [
            column("id", RivetType::Int64, false),
            column("at", nanos, false),
        ];
        let want = vec![
            ("id", RivetType::Int64.label(), false),
            ("at", later[1].rivet_type.label(), true),
        ];
        for known in [false, true] {
            for backwards in [false, true] {
                let mut pages = vec![
                    page(&plan, &first, &[]),
                    page(&plan, &later, &["at", "elsewhere"]),
                    page(&plan, &[], &[]),
                ];
                if backwards {
                    pages.reverse();
                }
                let (said, summary, _) = recorded(&plan, &TypePolicy::warn_only(), pages, known);
                said.unwrap();
                assert_eq!(shape(summary.open_mappings.as_deref().unwrap()), want);
                assert_eq!(summary.open_finer_than_microsecond, ["at"]);
                let changed = known.then_some(true);
                assert_eq!(summary.schema_changed, changed, "told over a baseline");
            }
        }
    }

    /// A column retyped after the run opened and before its first page is recorded as every page read it, and one a page reads narrower stays.
    #[test]
    fn a_column_retyped_before_the_first_page_is_recorded_as_read() {
        let plan = test_plan();
        for (of, want) in [
            (RivetType::Int64, RivetType::Int64),
            (RivetType::Date, RivetType::Date),
            (RivetType::Int16, RivetType::Int32),
        ] {
            let pages = vec![page(&plan, &[column("id", of, true)], &[])];
            let (said, summary, _) = recorded(&plan, &TypePolicy::warn_only(), pages, true);
            said.unwrap();
            let open = summary.open_mappings.unwrap();
            assert_eq!(shape(&open), [("id", want.label(), false)]);
        }
    }

    /// Columns the drift check of the run already judged are not judged again, so what it said of them stays.
    #[test]
    fn a_change_the_run_already_told_is_not_told_as_none() {
        let plan = test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let mut summary = RunSummary::new(&plan);
        let read = [column("c2", RivetType::Int64, true)];
        let columns = crate::pipeline::schema_drift::delivered_columns(&read);
        state
            .schemas()
            .store_schema(&plan.export_name, &columns)
            .unwrap();
        summary.open_mappings = Some(Vec::new());
        summary.schema_changed = Some(true);
        let policy = TypePolicy::warn_only();
        let units = page(&plan, &read, &[]);
        record_unit_columns((&plan, Some(&state)), &policy, units, &mut summary).unwrap();
        assert_eq!(summary.schema_changed, Some(true));
        assert_eq!(summary.open_mappings.unwrap().len(), 1);
    }

    /// Pages that read what the run opened with change no record.
    #[test]
    fn pages_of_the_opening_columns_record_nothing() {
        let plan = test_plan();
        let first = [column("id", RivetType::Int32, false)];
        let pages = vec![page(&plan, &first, &["id"]), page(&plan, &first, &["id"])];
        let (said, summary, _) = recorded(&plan, &TypePolicy::warn_only(), pages, true);
        said.unwrap();
        let open = summary.open_mappings.unwrap();
        assert_eq!(shape(&open), [("id", RivetType::Int32.label(), false)]);
        assert!(summary.open_finer_than_microsecond.is_empty());
        assert_eq!(summary.schema_changed, None);
    }

    /// A column two pages read as types that do not read equal stops the run with both types named once, whatever the policy and the order.
    #[test]
    fn a_column_read_as_two_types_stops_the_run() {
        let plan = test_plan();
        let page = |of: RivetType| page(&plan, &[column("day", of, true)], &[]);
        for [one, other] in [
            [RivetType::Date, RivetType::Int32],
            [RivetType::Int32, RivetType::Date],
        ] {
            let twice = joined(vec![page(one.clone()), page(other.clone())]);
            let pages = vec![twice, page(other), page(one)];
            let (said, summary, _) = recorded(&plan, &TypePolicy::warn_only(), pages, true);
            let said = said.unwrap_err();
            assert_eq!(code_of(&said), Some(codes::RUN_COLUMN_TYPE_CHANGED));
            let told = "hold column `day` as date (native) and as int32 (native), and one table";
            assert!(said.to_string().contains(told), "{said}");
            let open = summary.open_mappings.unwrap();
            assert_eq!(shape(&open), [("id", RivetType::Int32.label(), false)]);
        }
    }

    /// `on_schema_drift: fail` stops the run in which the column came, and the baseline stays.
    #[test]
    fn the_drift_policy_judges_a_column_that_came_during_the_run() {
        let mut plan = test_plan();
        plan.schema_drift_policy = SchemaDriftPolicy::Fail;
        let later = [
            column("id", RivetType::Int32, false),
            column("c2", RivetType::Int64, true),
        ];
        let pages = vec![page(&plan, &later, &[])];
        let (said, summary, state) = recorded(&plan, &TypePolicy::warn_only(), pages, true);
        assert_eq!(code_of(&said.unwrap_err()), Some(codes::RUN_SCHEMA_DRIFT));
        let held = summary
            .pending_baselines
            .in_force(&state, &plan.export_name);
        assert_eq!(held.unwrap().len(), 1);
    }

    /// A run with no record of its opening columns, or with no state, is left as it is.
    #[test]
    fn a_run_without_a_record_or_a_state_is_not_stopped() {
        let plan = test_plan();
        let later = || page(&plan, &[column("c2", RivetType::Int64, false)], &[]);
        let mut summary = RunSummary::new(&plan);
        let policy = TypePolicy::warn_only();
        record_unit_columns((&plan, None), &policy, later(), &mut summary).unwrap();
        assert!(summary.open_mappings.is_none());
        summary.open_mappings = Some(Vec::new());
        record_unit_columns((&plan, None), &policy, later(), &mut summary).unwrap();
        let open = summary.open_mappings.unwrap();
        assert_eq!(shape(&open), [("c2", RivetType::Int64.label(), true)]);
    }
}
