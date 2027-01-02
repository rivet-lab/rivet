//! The columns the units of one run read: every page and chunk tells its own, and the run records what they hold together.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Result, coded, codes};
use crate::pipeline::{RunSummary, manifest_writer, schema_drift};
use crate::plan::ResolvedRunPlan;
use crate::plan::type_probe::unit_mappings;
use crate::source::Described;
use crate::state::{LoadSpecColumn, ReadColumns, StateStore};
use crate::types::TypeMapping;
use crate::types::policy::TypePolicy;
use anyhow::OrCode as _;

/// A column two units of one run read as types whose values do not read equal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
struct Retyped {
    column: String,
    types: [String; 2],
}

/// The columns the units read so far, one entry per name in the order they came.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct UnitColumns {
    read: Vec<TypeMapping>,
    finer: BTreeSet<String>,
    /// The columns some unit read and another did not have.
    partial: BTreeSet<String>,
    retyped: BTreeSet<Retyped>,
    /// The unit taken in last: one equal to it tells nothing, for one comparison and no copy.
    last: Option<Box<UnitColumns>>,
    /// What the state held of the run before this process kept its first unit.
    pub(super) before: Option<Box<(ReadColumns, UnitColumns)>>,
}

/// [`UnitColumns`] as a run keeps them in the state for a process that continues it.
#[derive(serde::Serialize, serde::Deserialize)]
struct Kept {
    columns: Vec<LoadSpecColumn>,
    refusals: BTreeMap<String, String>,
    partial: BTreeSet<String>,
    retyped: BTreeSet<Retyped>,
}

impl UnitColumns {
    /// The columns one unit's read described.
    pub(super) fn of(described: &Described<'_>, plan: &ResolvedRunPlan) -> Result<Self> {
        Ok(Self {
            read: unit_mappings(described, &plan.column_overrides)?,
            finer: described.finer.iter().flat_map(|f| f.all()).collect(),
            ..Self::default()
        })
    }

    /// Take in the columns another unit read: a new one is added, and one of two types keeps the type that reads the values of both, or is noted as retyped. Whether that told anything new.
    pub(super) fn merge(&mut self, other: &UnitColumns) -> bool {
        if self.last.as_deref() == Some(other) {
            return false;
        }
        self.before = self.before.take().or_else(|| other.before.clone());
        let mut grew = false;
        if let ([_, ..], [_, ..]) = (&self.read[..], &other.read[..]) {
            for name in names_apart(&self.read, &other.read) {
                grew |= self.partial.insert(name);
            }
        }
        for name in &other.partial {
            grew |= self.partial.insert(name.clone());
        }
        let mut place = self.read.len();
        for new in other.read.iter().rev() {
            grew |= self.take(new.clone(), &mut place);
        }
        for name in &other.finer {
            grew |= self.finer.insert(name.clone());
        }
        for clash in &other.retyped {
            grew |= self.retyped.insert(clash.clone());
        }
        self.last = Some(Box::new(other.clone()));
        grew
    }

    /// Take in one column, a new one at `place`, which then is where the column stands; whether it told anything new.
    fn take(&mut self, new: TypeMapping, place: &mut usize) -> bool {
        let mut held = self.read.iter_mut().enumerate();
        let Some((at, held)) = held.find(|(_, m)| m.column_name == new.column_name) else {
            self.read.insert(*place, new);
            return true;
        };
        *place = at;
        let [was, now] = [&*held, &new].map(LoadSpecColumn::from_mapping);
        if now.reads_equal_as(&was) {
            return false;
        }
        if was.reads_equal_as(&now) {
            *held = new;
            return true;
        }
        let spelled =
            |m: &TypeMapping| format!("{} ({})", m.rivet_type.label(), m.source_native_type);
        let mut types = [spelled(held), spelled(&new)];
        types.sort();
        let column = new.column_name;
        self.retyped.insert(Retyped { column, types })
    }

    /// The form the state keeps.
    fn to_json(&self) -> Result<String> {
        let finer: Vec<String> = self.finer.iter().cloned().collect();
        let column = |m| LoadSpecColumn::from_mapping(m).marked_finer(&finer);
        let refusal = |m: &TypeMapping| Some((m.column_name.clone(), m.refusal.clone()?));
        let kept = Kept {
            columns: self.read.iter().map(column).collect(),
            refusals: self.read.iter().filter_map(refusal).collect(),
            partial: self.partial.clone(),
            retyped: self.retyped.clone(),
        };
        serde_json::to_string(&kept).or_code(&codes::INTERNAL_RUN_INVARIANT)
    }

    /// The columns the state kept as `json`.
    fn from_json(json: &str) -> Result<Self> {
        if json.is_empty() {
            return Ok(Self::default());
        }
        let mut kept: Kept = serde_json::from_str(json).or_code(&codes::STATE_RECORD_UNREADABLE)?;
        let finer = kept.columns.iter().filter(|c| c.finer_than_microsecond);
        let finer = finer.map(|c| c.name.clone()).collect();
        let column = |c: &LoadSpecColumn| TypeMapping {
            refusal: kept.refusals.remove(&c.name),
            ..c.to_mapping()
        };
        Ok(Self {
            read: kept.columns.iter().map(column).collect(),
            finer,
            partial: kept.partial,
            retyped: kept.retyped,
            last: None,
            before: None,
        })
    }

    /// Keep in the state what `new` tells beyond `self`, the columns this process has told of `run_id` before.
    pub(super) fn keep_beyond(
        &mut self,
        new: &UnitColumns,
        plan: &ResolvedRunPlan,
        run: (&StateStore, &str),
    ) -> Result<()> {
        if !plan.strategy.is_resumable()
            || self.last.as_deref() == Some(new)
            || !self.clone().merge(new)
            || seeded!("resume-forgets-the-columns-it-takes-over", true, false)
        {
            return Ok(());
        }
        let (mut read, before) = self.taken_over(plan, run)?;
        let mut all = before.clone();
        all.merge(self);
        if all.merge(new) {
            read.keep(run.0, &all.to_json()?)?;
        }
        self.before = Some(Box::new((read, before)));
        Ok(())
    }

    /// What an earlier process of the run `run_id` left in the state, asked once.
    fn taken_over(
        &mut self,
        plan: &ResolvedRunPlan,
        (state, run_id): (&StateStore, &str),
    ) -> Result<(ReadColumns, UnitColumns)> {
        if let Some(asked) = self.before.take() {
            return Ok(*asked);
        }
        let read = ReadColumns::of_run(state, run_id)?;
        let before = match read.kept() {
            Some(json) => Self::from_json(json)?,
            None => Self::of_an_older_rivet(plan, state, run_id)?,
        };
        Ok((read, before))
    }

    /// The columns of the parts a rivet that kept none left in `run_id`: those the last finished run of the export, or of the export a split unit belongs to, recorded. Empty for a run without such parts.
    fn of_an_older_rivet(plan: &ResolvedRunPlan, state: &StateStore, run_id: &str) -> Result<Self> {
        let export = &plan.export_name;
        if state.parts().list_files_for_run(run_id)?.is_empty()
            || seeded!("resume-forgets-the-columns-it-takes-over", true, false)
        {
            return Ok(Self::default());
        }
        let specs = state.load_specs();
        let parent = export.rsplit_once('#').filter(|_| plan.is_split_unit);
        let names = [Some(export.as_str()), parent.map(|(parent, _)| parent)];
        let recorded = |name| specs.load_spec(name, None, &plan.source.state_key());
        let finished: Vec<_> = names
            .into_iter()
            .flatten()
            .map(recorded)
            .collect::<Result<_>>()?;
        let last = finished
            .into_iter()
            .flatten()
            .max_by_key(|spec| spec.captured_at.clone());
        let columns = last.map_or_else(Vec::new, |spec| spec.columns);
        if columns.is_empty() {
            log::warn!(
                "export '{export}': an older rivet started the run '{run_id}' and no run of the \
                 export has finished, so the types of the columns it read are not known; if a \
                 column of the source changed its type since that run stopped, start the export \
                 over instead of continuing it"
            );
        }
        Ok(Self {
            read: columns.iter().map(LoadSpecColumn::to_mapping).collect(),
            ..Self::default()
        })
    }

    /// These columns with the ones read by an earlier process of the run `run_id`.
    fn with_those_taken_over(
        mut self,
        (plan, state): (&ResolvedRunPlan, Option<&StateStore>),
        run_id: &str,
    ) -> Result<Self> {
        let Some(state) = state.filter(|_| plan.strategy.is_resumable()) else {
            return Ok(self);
        };
        let (_, mut all) = self.taken_over(plan, (state, run_id))?;
        all.merge(&self);
        Ok(all)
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
                 then run the export again, a split without `--resume`: it reads the rows of this run again, each column under \
                 the type it has then",
                told.join("; ")
            ),
        ))
    }

    /// The names, of `open` and of what the whole run `all` read, that the source had lost when these units, the ones of this process, were read.
    fn gone(&self, open: &[TypeMapping], all: &UnitColumns) -> Vec<String> {
        let names = open.iter().chain(&all.read).map(|m| &m.column_name);
        let lost = |name: &&String| {
            let missed = !self.read.is_empty() && !holds(&self.read, name);
            match holds(open, name) {
                true => missed || self.partial.contains(*name),
                false => !holds(&self.read, name),
            }
        };
        names.filter(lost).cloned().collect()
    }

    /// The columns the record `open` of the run does not hold as its units read them; one that some unit or the record lacks is NULL in the rows read without it.
    fn beyond(self, open: &[TypeMapping]) -> Vec<TypeMapping> {
        let partial = self.partial;
        let differs = |m: TypeMapping| {
            let held = open.iter().find(|o| o.column_name == m.column_name);
            let fits = held.is_some_and(|o| {
                LoadSpecColumn::from_mapping(&m).reads_equal_as(&LoadSpecColumn::from_mapping(o))
            });
            let nullable = held.is_none_or(|o| o.nullable) || partial.contains(&m.column_name);
            let fits = fits && held.is_some_and(|o| o.nullable == nullable);
            (!fits).then_some(TypeMapping { nullable, ..m })
        };
        self.read.into_iter().filter_map(differs).collect()
    }
}

/// Whether `columns` hold one called `name`.
fn holds(columns: &[TypeMapping], name: &str) -> bool {
    columns.iter().any(|m| m.column_name == name)
}

/// The names only one of `a` and `b` holds.
fn names_apart(a: &[TypeMapping], b: &[TypeMapping]) -> Vec<String> {
    let in_a = a.iter().filter(|m| !holds(b, &m.column_name));
    let in_b = b.iter().filter(|m| !holds(a, &m.column_name));
    in_a.chain(in_b).map(|m| m.column_name.clone()).collect()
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
    let own = units.clone();
    let units = units.with_those_taken_over((plan, state), &summary.run_id)?;
    units.refuse_retyped(&plan.export_name)?;
    let Some(open) = summary.open_mappings.as_mut() else {
        return Ok(());
    };
    let gone = own.gone(open, &units);
    let finer = units.finer.clone();
    let names = units.read.iter().map(|m| m.column_name.clone());
    let places: BTreeMap<String, usize> = names.zip(0..).collect();
    let later = units.beyond(open);
    if seeded!("run-records-the-first-page-only", true, false) {
        return Ok(());
    }
    let subject = format!("export '{}'", plan.export_name);
    let later = crate::types::plan_columns(later, policy, &subject)?;
    let delivered = schema_drift::delivered_columns(&later);
    let named = |name: &String| holds(&later, name);
    if let Some(columns) = &mut summary.earlier_rows.columns {
        columns.extend(delivered.iter().cloned());
        columns.sort_by_key(|c| places.get(&c.name));
        columns.dedup_by_key(|c| c.name.clone());
    }
    let as_opened = later.is_empty() && gone.is_empty();
    put(
        &mut summary.open_finer_than_microsecond,
        finer.into_iter().filter(named).collect(),
        |name| name,
    );
    put(open, later, |m| &m.column_name);
    for lost in open.iter_mut().filter(|m| gone.contains(&m.column_name)) {
        lost.nullable = true;
    }
    let Some(state) = state.filter(|_| !as_opened) else {
        return Ok(());
    };
    let baseline = summary.pending_baselines.in_force(state, &plan.export_name);
    let Some(held) = baseline else {
        return Ok(());
    };
    let mut columns = held.clone();
    put(&mut columns, delivered, |c| &c.name);
    if columns != held {
        manifest_writer::record_run_columns_fingerprint(summary, &columns);
    }
    if seeded!("run-hides-a-column-dropped-under-it", false, true) {
        columns.retain(|c| !gone.contains(&c.name));
    }
    if columns == held {
        return Ok(());
    }
    schema_drift::check_and_persist(
        state,
        &plan.export_name,
        &columns,
        plan.schema_drift_policy,
        summary,
    )
}

/// Refuse to put what a repair read into the finished run `run_id` when the columns that run recorded do not hold it.
pub(super) fn refuse_beyond_finished_run(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    run_id: &str,
    repaired: UnitColumns,
) -> Result<()> {
    let recorded = state
        .load_specs()
        .load_spec_of_run(&plan.export_name, None, run_id)?;
    let Some(recorded) = recorded else {
        return Ok(());
    };
    let recorded: Vec<TypeMapping> = recorded.columns.iter().map(|c| c.to_mapping()).collect();
    let mut all = UnitColumns {
        read: recorded.clone(),
        ..UnitColumns::default()
    };
    all.merge(&repaired);
    let mut apart: Vec<String> = all.retyped.iter().map(|r| r.column.clone()).collect();
    apart.extend(all.beyond(&recorded).into_iter().map(|m| m.column_name));
    if apart.is_empty() || seeded!("repair-puts-other-columns-into-a-run", true, false) {
        return Ok(());
    }
    Err(coded(
        codes::RUN_COLUMN_TYPE_CHANGED,
        format!(
            "export '{}': the source changed after the run '{run_id}' read it: `{}` is not the \
             column that run recorded, so its table cannot take the chunks read again. The run \
             and its manifest stay as they were; the parts this repair wrote are not in it. \
             Run the export again: it reads every chunk under the columns the source has now",
            plan.export_name,
            apart.join("`, `")
        ),
    ))
}

#[cfg(test)]
mod tests {
    use crate::config::SchemaDriftPolicy;
    use crate::error::{Result, code_of, codes};
    use crate::pipeline::RunSummary;
    use crate::pipeline::unit_columns::{
        UnitColumns, record_unit_columns, refuse_beyond_finished_run,
    };
    use crate::plan::ResolvedRunPlan;
    use crate::plan::test_support::test_plan;
    use crate::source::{Described, Finer};
    use crate::state::{LoadSpecColumn, ReadColumns, StateStore};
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
            all.merge(&page);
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
                let delivered = crate::pipeline::schema_drift::delivered_columns(
                    summary.open_mappings.as_deref().unwrap(),
                );
                let print = known.then(|| crate::state::schema_fingerprint(&delivered));
                assert_eq!(summary.schema_fingerprint, print);
            }
        }
    }

    /// A column that came during the run stands for the next one where the source has it, in any order of the pages, and the others keep the number the catalog gave them.
    #[test]
    fn the_next_run_is_judged_by_the_columns_in_the_order_of_the_source() {
        let plan = test_plan();
        let [id, came, v] = ["id", "came", "v"].map(|n| column(n, RivetType::Int64, true));
        let first = page(&plan, &[id.clone(), v.clone()], &[]);
        let later = page(&plan, &[id.clone(), came, v.clone()], &[]);
        for pages in [[first.clone(), later.clone()], [later, first]] {
            let state = StateStore::open_in_memory().unwrap();
            let mut summary = RunSummary::new(&plan);
            let open = vec![id.clone(), v.clone()];
            let mut columns = crate::pipeline::schema_drift::delivered_columns(&open);
            for (column, number) in columns.iter_mut().zip(1..) {
                column.mark = Some(crate::state::CatalogMark::numbered(number));
            }
            summary.earlier_rows.columns = Some(columns);
            summary.open_mappings = Some(open);
            let (run, policy) = ((&plan, Some(&state)), TypePolicy::warn_only());
            record_unit_columns(run, &policy, joined(pages.into()), &mut summary).unwrap();
            let judged = summary.earlier_rows.columns.unwrap().into_iter();
            let judged: Vec<_> = judged.map(|c| (c.name, c.mark.map(|m| m.number))).collect();
            let want = [("id", Some(1)), ("came", None), ("v", Some(2))];
            assert_eq!(judged, want.map(|(n, mark)| (n.to_string(), mark)));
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

    /// A plan whose run a later process may continue, over a state that holds the run `r1`.
    fn continued_plan() -> (ResolvedRunPlan, StateStore) {
        let mut plan = test_plan();
        plan.strategy = crate::plan::ExtractionStrategy::Chunked(crate::plan::ChunkedPlan {
            column: "id".into(),
            chunk_size: 10,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            checkpoint: true,
            max_attempts: 1,
        });
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .open_chunk_run(&plan.progress_key(), "r1", "h", 3, &[(1, 9)])
            .unwrap();
        (plan, state)
    }

    /// The columns units read before a run stopped count with those of the process that continues it: another type stops it, and a column one side lacks is NULL there.
    #[test]
    fn a_continued_run_counts_the_columns_read_before_it_stopped() {
        let (plan, state) = continued_plan();
        let id = column("id", RivetType::Int64, false);
        let was = [
            id.clone(),
            column("n", RivetType::Int32, true),
            column("gone", RivetType::Int64, false),
        ];
        let mut of_one = UnitColumns::default();
        for _ in 0..2 {
            let told = page(&plan, &was, &["gone"]);
            of_one.keep_beyond(&told, &plan, (&state, "r1")).unwrap();
        }
        let policy = TypePolicy::warn_only();
        let ended = |run: &str, now: RivetType| {
            let read = [
                id.clone(),
                column("n", now, true),
                column("came", RivetType::Int64, false),
            ];
            let mut summary = RunSummary::new(&plan);
            summary.run_id = run.into();
            summary.open_mappings = Some(read.to_vec());
            let told = page(&plan, &read, &[]);
            record_unit_columns((&plan, Some(&state)), &policy, told, &mut summary)
                .map(|()| summary)
        };
        let stopped = ended("r1", RivetType::Date).map(|_| ()).unwrap_err();
        assert_eq!(code_of(&stopped), Some(codes::RUN_COLUMN_TYPE_CHANGED));
        assert!(ended("r2", RivetType::Date).is_ok(), "another run");
        let summary = ended("r1", RivetType::Int64).unwrap();
        assert_eq!(summary.open_finer_than_microsecond, ["gone"]);
        assert_eq!(
            shape(&summary.open_mappings.unwrap()),
            [
                ("id", RivetType::Int64.label(), false),
                ("n", RivetType::Int64.label(), true),
                ("came", RivetType::Int64.label(), true),
                ("gone", RivetType::Int64.label(), true),
            ]
        );
    }

    /// A unit tells something new when it alone brings, lacks, widens, refines or retypes a column, and nothing when it repeats.
    #[test]
    fn a_unit_tells_what_it_adds_and_a_repeated_one_tells_nothing() {
        let plan = test_plan();
        let id = |of: RivetType| column("id", of, false);
        let n = column("n", RivetType::Int32, true);
        let first = page(&plan, &[id(RivetType::Int32), n.clone()], &[]);
        let bare = UnitColumns::default();
        let clash = joined(vec![
            page(&plan, &[id(RivetType::Int32)], &[]),
            page(&plan, &[id(RivetType::Date)], &[]),
        ]);
        let retyped = UnitColumns {
            retyped: clash.retyped,
            ..bare.clone()
        };
        let partial = UnitColumns {
            partial: ["n".into()].into(),
            ..bare.clone()
        };
        for (what, held, unit) in [
            ("brings", &bare, first.clone()),
            ("lacks", &first, page(&plan, &[id(RivetType::Int32)], &[])),
            (
                "widens",
                &first,
                page(&plan, &[id(RivetType::Int64), n], &[]),
            ),
            ("refines", &first, page(&plan, &[], &["n"])),
            ("lacked before", &first, partial),
            ("retyped before", &first, retyped),
        ] {
            let mut all = held.clone();
            assert!(all.merge(&unit), "{what}");
            assert!(!all.merge(&unit), "{what}, again");
            all.last = None;
            assert!(!all.merge(&unit), "{what}, after another unit");
        }
    }

    /// The state gives back a column with the refusal it had, and only a unit that tells more in a run that can be continued is kept.
    #[test]
    fn the_state_keeps_what_a_later_process_needs_and_no_more() {
        let (mut plan, state) = continued_plan();
        let kept = || {
            ReadColumns::of_run(&state, "r1")
                .unwrap()
                .kept()
                .unwrap()
                .to_string()
        };
        let refused = column("n", RivetType::Int32, true).with_refusal("cast it");
        let told = page(&plan, &[refused], &[]);
        let before = kept();
        told.clone()
            .keep_beyond(&told, &plan, (&state, "r1"))
            .unwrap();
        assert_eq!(kept(), before, "told before");
        let resumable = std::mem::replace(&mut plan.strategy, test_plan().strategy);
        let mut none = UnitColumns::default();
        none.keep_beyond(&told, &plan, (&state, "r1")).unwrap();
        assert_eq!(kept(), before, "never continued");
        plan.strategy = resumable;
        none.keep_beyond(&told, &plan, (&state, "r1")).unwrap();
        let back = UnitColumns::from_json(&kept()).unwrap();
        assert_eq!(back.read[0].refusal.as_deref(), Some("cast it"));
    }

    /// A split unit an older rivet left is judged by the newer of its own record and its parent's; the name alone makes no unit.
    #[test]
    fn a_split_unit_of_an_older_rivet_is_judged_by_its_parent_too() {
        let (mut plan, state) = continued_plan();
        plan.export_name = "orders#0".into();
        state.progress().forget_run_shape("r1").unwrap();
        state
            .parts()
            .record_file(crate::state::FilePart {
                run_id: "r1",
                export_name: &plan.export_name,
                file_name: "p",
                rows: 3,
                bytes: 5,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
            .unwrap();
        let key = plan.source.state_key();
        let finished = |name: &str, of: RivetType| {
            let columns = [LoadSpecColumn::from_mapping(&column("n", of, true))];
            let specs = state.load_specs();
            specs.record_load_spec(name, None, &key, &columns, None, name)
        };
        let judged_by = |split: bool| {
            let mut plan = plan.clone();
            plan.is_split_unit = split;
            let read = UnitColumns::of_an_older_rivet(&plan, &state, "r1").unwrap();
            read.read.into_iter().map(|m| m.rivet_type).next()
        };
        finished("orders", RivetType::Date).unwrap();
        assert_eq!(judged_by(true), Some(RivetType::Date));
        assert_eq!(judged_by(false), None, "another export");
        std::thread::sleep(std::time::Duration::from_millis(2));
        finished("orders#0", RivetType::Int32).unwrap();
        assert_eq!(judged_by(true), Some(RivetType::Int32));
        std::thread::sleep(std::time::Duration::from_millis(2));
        finished("orders", RivetType::Int64).unwrap();
        assert_eq!(judged_by(true), Some(RivetType::Int64));
    }

    /// Workers of one run keep the columns of each unit, and a unit that repeats them writes nothing.
    #[test]
    fn the_workers_of_a_run_keep_the_columns_of_every_unit() {
        let (plan, state) = continued_plan();
        let fan = crate::pipeline::fan_in::FanIn::default();
        let keep = |name: &str| {
            let told = page(&plan, &[column(name, RivetType::Int64, true)], &[]);
            fan.observe(crate::pipeline::commit::Observations {
                columns: told.clone(),
                ..Default::default()
            });
            fan.keep_columns(&told, &plan, (&state, "r1")).unwrap();
            let kept = ReadColumns::of_run(&state, "r1")
                .unwrap()
                .kept()
                .unwrap()
                .to_string();
            shape(&UnitColumns::from_json(&kept).unwrap().read).len()
        };
        assert_eq!([keep("a"), keep("b")], [1, 2]);
        let mut columns = ReadColumns::of_run(&state, "r1").unwrap();
        columns.keep(&state, "").unwrap();
        assert_eq!(keep("a"), 0, "told before");
    }

    /// A run an older rivet left with parts and no columns is judged by the columns of the last finished run.
    #[test]
    fn a_run_of_an_older_rivet_is_judged_by_the_last_finished_run() {
        let (plan, state) = continued_plan();
        state.progress().forget_run_shape("r1").unwrap();
        let n = |of: RivetType| [column("n", of, true)];
        let parts = state.parts();
        let part = |run_id: &str| {
            parts.record_file(crate::state::FilePart {
                run_id,
                export_name: &plan.export_name,
                file_name: run_id,
                rows: 3,
                bytes: 5,
                format: "parquet",
                compression: None,
                cursor_high: None,
                content_fingerprint: "",
                content_md5: "",
            })
        };
        let policy = TypePolicy::warn_only();
        let ended_as = |run_id: &str, now: RivetType, keeps: bool| {
            let told = page(&plan, &n(now.clone()), &[]);
            if keeps {
                let mut of_one = UnitColumns::default();
                of_one.keep_beyond(&told, &plan, (&state, run_id)).unwrap();
            }
            let mut summary = RunSummary::new(&plan);
            summary.run_id = run_id.into();
            summary.open_mappings = Some(n(now).to_vec());
            record_unit_columns((&plan, Some(&state)), &policy, told, &mut summary)
                .map_err(|e| code_of(&e))
        };
        let ended = |now: RivetType, keeps: bool| ended_as("r1", now, keeps);
        part("r1").unwrap();
        assert_eq!(ended(RivetType::Date, false), Ok(()), "nothing to ask");
        let last = n(RivetType::Int32).map(|m| LoadSpecColumn::from_mapping(&m));
        let key = plan.source.state_key();
        let specs = state.load_specs();
        specs
            .record_load_spec(&plan.export_name, None, &key, &last, None, "r0")
            .unwrap();
        let stop = Err(Some(codes::RUN_COLUMN_TYPE_CHANGED));
        assert_eq!(ended(RivetType::Int32, false), Ok(()), "not changed");
        assert_eq!(ended(RivetType::Date, false), stop, "no page left to read");
        assert_eq!(ended(RivetType::Date, true), stop, "the rest read here");
        assert_eq!(ended_as("r9", RivetType::Date, false), Ok(()), "no parts");
    }

    /// A repair of a finished run takes the columns that run recorded, one of them gone included, and no others.
    #[test]
    fn a_repair_of_other_columns_is_refused() {
        let (plan, state) = continued_plan();
        let id = column("id", RivetType::Int64, false);
        let n = |of: RivetType| column("n", of, true);
        let run = [id.clone(), n(RivetType::Int32)].map(|m| LoadSpecColumn::from_mapping(&m));
        let specs = state.load_specs();
        specs
            .record_load_spec(&plan.export_name, None, "src", &run, None, "r1")
            .unwrap();
        let repaired = |run: &str, columns: &[TypeMapping]| {
            refuse_beyond_finished_run(&plan, &state, run, page(&plan, columns, &[]))
        };
        let refused = |columns: &[TypeMapping]| code_of(&repaired("r1", columns).unwrap_err());
        let stop = Some(codes::RUN_COLUMN_TYPE_CHANGED);
        assert!(repaired("r1", &[id.clone(), n(RivetType::Int32)]).is_ok());
        assert!(repaired("r1", std::slice::from_ref(&id)).is_ok(), "gone");
        assert_eq!(refused(&[id.clone(), n(RivetType::Int64)]), stop, "wider");
        assert_eq!(refused(&[id.clone(), n(RivetType::Date)]), stop, "retyped");
        let came = column("came", RivetType::Int64, true);
        assert_eq!(refused(&[id.clone(), n(RivetType::Int32), came]), stop);
        assert_eq!(refused(&[n(RivetType::Int32)]), stop, "a NOT NULL one gone");
        let unknown = repaired("r0", &[id, n(RivetType::Date)]);
        assert!(unknown.is_ok(), "a run without a record");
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

    /// A column some page or every page of the run lacks is told as removed, and stays in the record of the run for the pages that read it.
    #[test]
    fn a_column_dropped_while_the_run_read_is_told() {
        let mut plan = test_plan();
        let id = column("id", RivetType::Int32, false);
        let both = [id.clone(), column("gone", RivetType::Int64, false)];
        let all = page(&plan, &both, &[]);
        let rest = page(&plan, std::slice::from_ref(&id), &[]);
        let judged = |plan: &ResolvedRunPlan, units: UnitColumns| {
            let state = StateStore::open_in_memory().unwrap();
            let columns = crate::pipeline::schema_drift::delivered_columns(&both);
            state
                .schemas()
                .store_schema(&plan.export_name, &columns)
                .unwrap();
            let mut summary = RunSummary::new(plan);
            summary.open_mappings = Some(both.to_vec());
            let policy = TypePolicy::warn_only();
            let said = record_unit_columns((plan, Some(&state)), &policy, units, &mut summary);
            (said, summary)
        };
        let some = joined(vec![all.clone(), rest.clone()]);
        for units in [some.clone(), rest] {
            let (said, summary) = judged(&plan, units);
            said.unwrap();
            assert_eq!(summary.schema_changed, Some(true));
            let gone = ("gone", RivetType::Int64.label(), true);
            assert_eq!(shape(&summary.open_mappings.unwrap())[1], gone);
        }
        let (said, summary) = judged(&plan, all);
        said.unwrap();
        assert_eq!(summary.schema_changed, None, "every page read it");
        plan.schema_drift_policy = SchemaDriftPolicy::Fail;
        let stopped = judged(&plan, some).0.unwrap_err();
        assert_eq!(code_of(&stopped), Some(codes::RUN_SCHEMA_DRIFT));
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
