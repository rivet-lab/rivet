//! Columns the source renamed after rows of them were delivered: the loaded tables take the new name, and an older part is read under the names it holds.

use std::collections::{BTreeMap, HashMap};

use crate::error::{Result, coded, codes};
use crate::load::TargetLoader;
use crate::load::cdc::CompactOrder;
use crate::load::missing_tables::{is_whole_pass, remedy, whole_table_again};
use crate::load::plan::{LoadMode, LoadPlan, Rename, file_name, folded};
use crate::load::reconcile::resolve_parts;
use crate::manifest::RunManifest;
use crate::source::cdc::checkpoint_identity::RECOVER;
use crate::types::target::{FileColumn, TargetColumnSpec};
use anyhow::OrCode as _;

/// Giving a column of a loaded table another name, where the warehouse can.
pub trait RenameControl {
    /// The tables behind `table` that hold rows of the source, whether they exist or not.
    fn tables_with_rows(&self, table: &str) -> Vec<String>;

    /// The columns of `table` in their order; none when it is absent or no table.
    fn held_columns(&self, table: &str) -> Result<Vec<HeldColumn>>;

    /// Give column `from` of `table` the name `to`, its values and place kept.
    fn rename_column(&self, table: &str, from: &str, to: &str) -> Result<()>;
}

/// One column of a loaded table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldColumn {
    pub name: String,
    /// Whether the table is sorted, clustered or partitioned by it.
    pub lays_out: bool,
}

/// The renames the runs of one load state, oldest first, and the ones each part was written before.
#[derive(Debug, Default)]
pub struct Renames {
    steps: Vec<Rename>,
    /// The first step after each part that has one, by the part's object key.
    older_parts: HashMap<String, usize>,
    /// The first step after the end of each run, by its manifest's key.
    ended: HashMap<String, usize>,
    /// The (file name, warehouse name) of each column spelled with look-alike letters.
    lookalikes: Vec<Rename>,
}

/// Parts whose files name their columns alike, and the load's columns as those files hold them.
#[derive(Debug)]
pub struct PartGroup {
    pub uris: Vec<String>,
    pub specs: Vec<TargetColumnSpec>,
}

/// `runs` in the order they ended.
pub(crate) fn oldest_first(runs: &[(String, RunManifest)]) -> Result<Vec<&(String, RunManifest)>> {
    let mut dated = runs
        .iter()
        .map(|run| {
            let ended = chrono::DateTime::parse_from_rfc3339(&run.1.finished_at)
                .or_code(&codes::LOAD_RUN_NOT_LOADABLE)?;
            Ok((ended, run))
        })
        .collect::<Result<Vec<_>>>()?;
    dated.sort_by_key(|(ended, _)| *ended);
    Ok(dated.into_iter().map(|(_, run)| run).collect())
}

/// The name a column called `name` before `steps` has after them.
fn name_after(steps: &[Rename], name: &str) -> String {
    let step = |name: String, (from, to): &Rename| match name == *from {
        true => to.clone(),
        false => name,
    };
    steps.iter().fold(name.to_string(), step)
}

/// The name a column called `name` after `steps` had before them, or `None` when another column had left the name to it.
fn name_before(steps: &[Rename], name: &str) -> Option<String> {
    steps
        .iter()
        .rev()
        .try_fold(name.to_string(), |name, (from, to)| match name {
            name if name == *to => Some(from.clone()),
            name if name == *from => None,
            name => Some(name),
        })
}

/// The start of the run after which the renames of `runs` count: a warehouse that renames no column goes by the latest whole pass, which brings every row again under the names of its own columns.
fn renames_count_after(plan: &LoadPlan, runs: &[(String, RunManifest)]) -> Option<String> {
    if plan.mode != LoadMode::Incremental || plan.load.target.kind().renames_a_column() {
        return None;
    }
    let passes = runs.iter().filter(|(_, m)| is_whole_pass(m));
    passes.map(|(_, m)| m.started_at.clone()).max()
}

impl Renames {
    /// The renames `runs` state of the table `plan` loads.
    pub fn of(plan: &LoadPlan, runs: &[(String, RunManifest)]) -> Result<Self> {
        let after = renames_count_after(plan, runs);
        let counts = |m: &RunManifest| after.as_ref().is_none_or(|pass| m.started_at > *pass);
        let states = |(_, m): &(String, RunManifest)| m.renamed_columns.is_some() && counts(m);
        if plan.mode == LoadMode::Full
            || !runs.iter().any(states)
            || seeded!("load-leaves-a-renamed-column", true, false)
        {
            return Ok(Self::default());
        }
        let mut all = Self {
            lookalikes: plan.renames.clone(),
            ..Self::default()
        };
        let mut before_part = Vec::new();
        for (key, m) in oldest_first(runs)? {
            let own = m.renamed_columns.as_deref().filter(|_| counts(m));
            let own = own.unwrap_or_default();
            for (i, part) in resolve_parts(key, m).enumerate() {
                let written = own.iter().filter(|r| r.parts_before.unwrap_or(0) <= i);
                before_part.push((part, all.steps.len() + written.count()));
            }
            let steps = own.iter().map(|r| (r.from.clone(), r.to.clone()));
            all.steps.extend(steps);
            all.ended.insert(key.clone(), all.steps.len());
        }
        let last = all.steps.len();
        all.older_parts = before_part.into_iter().filter(|(_, k)| *k < last).collect();
        Ok(all)
    }

    /// Whether no run states a rename.
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// The names columns had before a rename.
    pub fn former_names(&self) -> impl Iterator<Item = String> + '_ {
        self.steps.iter().map(|(from, _)| from.clone())
    }

    /// The name now of the column the run of `manifest` ended with as `column`.
    pub fn name_now(&self, manifest: &str, column: &str) -> String {
        let since = self.ended.get(manifest).and_then(|&k| self.steps.get(k..));
        name_after(since.unwrap_or_default(), column)
    }

    /// The name now of a column the loaded tables hold as `column`.
    pub(crate) fn name_of_loaded(&self, column: &str) -> String {
        name_after(&self.steps, column)
    }

    /// `uris` grouped by the names their files hold, oldest first, each group with `specs` read under them.
    pub fn groups(&self, specs: &[TargetColumnSpec], uris: &[String]) -> Result<Vec<PartGroup>> {
        let mut by_step: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for uri in uris {
            let (_, key) = crate::load::split_object_uri(uri)?;
            let since = self.older_parts.get(key);
            let since = since.copied().unwrap_or(self.steps.len());
            by_step.entry(since).or_default().push(uri.clone());
        }
        let groups = by_step.into_iter().map(|(since, uris)| PartGroup {
            uris,
            specs: self.specs_before(self.steps.get(since..).unwrap_or_default(), specs),
        });
        Ok(groups.collect())
    }

    /// `specs` as a file written before `steps` holds them.
    fn specs_before(&self, steps: &[Rename], specs: &[TargetColumnSpec]) -> Vec<TargetColumnSpec> {
        let read = |spec: &TargetColumnSpec| {
            let now = file_name(&self.lookalikes, &spec.column_name);
            let held = match name_before(steps, now) {
                Some(held) if held == now => None,
                Some(held) => Some(FileColumn::Named(held)),
                None => Some(FileColumn::Absent),
            };
            TargetColumnSpec {
                read_from: held,
                ..spec.clone()
            }
        };
        specs.iter().map(read).collect()
    }

    /// The names of `step` as the warehouse of `plan` spells them.
    fn in_warehouse(plan: &LoadPlan, (from, to): &Rename) -> Rename {
        match plan.load.target.renames_lookalikes() {
            true => (folded(from), folded(to)),
            false => (from.clone(), to.clone()),
        }
    }

    /// The statements each table of `plan` needs to take the renames, as (table, from, to); an error when one cannot take them. Writes nothing.
    pub fn owed(
        &self,
        plan: &LoadPlan,
        loader: &dyn TargetLoader,
    ) -> Result<Vec<(String, String, String)>> {
        if self.is_empty() {
            return Ok(Vec::new());
        }
        let Some(control) = loader.renames() else {
            let untaken = self.untaken(plan, loader)?;
            return match untaken.is_empty() {
                true => Ok(Vec::new()),
                false => Err(refusal(
                    plan,
                    &format!(
                        "the source renamed column(s) {}, and a {} load cannot rename a column yet",
                        listed(&untaken),
                        plan.load.target.name()
                    ),
                )),
            };
        };
        let mut owed = Vec::new();
        for table in control.tables_with_rows(&plan.table) {
            let mut held = control.held_columns(&table)?;
            for step in &self.steps {
                let step = Self::in_warehouse(plan, step);
                if take(plan, loader, &loader.fqtn(&table), &mut held, &step)? {
                    owed.push((table.clone(), step.0, step.1));
                }
            }
        }
        Ok(owed)
    }

    /// The renames a warehouse that gives none to its tables is without: to another name of its own, while the loaded table or a part to load holds the older one.
    fn untaken(&self, plan: &LoadPlan, loader: &dyn TargetLoader) -> Result<Vec<&Rename>> {
        let mut held = loader.column_names(&plan.table)?;
        held.extend(loader.column_names(&format!("{}__changes", plan.table))?);
        let owed = |(at, (from, to)): &(usize, &Rename)| {
            let in_table = held.iter().any(|name| loader.same_column(name, from));
            let in_part = self.older_parts.values().any(|since| since <= at);
            !loader.same_column(from, to) && (in_table || in_part)
        };
        let steps = self.steps.iter().enumerate().filter(owed);
        Ok(steps.map(|(_, step)| step).collect())
    }
}

/// `steps` as a message lists them.
fn listed(steps: &[&Rename]) -> String {
    let step = |(from, to): &&Rename| format!("`{from}` to `{to}`");
    steps.iter().map(step).collect::<Vec<_>>().join(", ")
}

/// Take `step` in the columns `held` of the table `fqtn`; whether the table still owes it.
fn take(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    fqtn: &str,
    held: &mut [HeldColumn],
    (from, to): &Rename,
) -> Result<bool> {
    let place = |name: &str| held.iter().position(|c| loader.same_column(&c.name, name));
    let Some(at) = place(from).filter(|_| !loader.same_column(from, to)) else {
        return Ok(false);
    };
    if let Some(taken) = place(to) {
        let wanted = |name: &str| {
            let named = |s: &TargetColumnSpec| loader.same_column(&s.column_name, name);
            plan.specs.iter().any(named)
        };
        if taken < at && wanted(from) && wanted(to) {
            log::warn!(
                target: "rivet::load::renamed",
                "`{fqtn}` holds both `{from}` and `{to}`: read as renamed by an earlier load, with \
                 the `{from}` there now added after it"
            );
            return Ok(false);
        }
        return Err(refusal(
            plan,
            &format!(
                "the source renamed column `{from}` to `{to}`, but `{fqtn}` already holds a column \
                 `{to}`, so the values of `{from}` cannot take the name"
            ),
        ));
    }
    if !crate::load::is_safe_load_ident(to) {
        return Err(crate::load::refused(
            codes::LOAD_IDENTIFIER_UNSAFE,
            format!(
                "`{}`: the source renamed column `{from}` to `{}`, which is not a plain SQL \
                 identifier ([A-Za-z_][A-Za-z0-9_]*). Rename it. Nothing was written.",
                plan.table,
                to.escape_default()
            ),
        ));
    }
    match held.get_mut(at) {
        Some(column) if column.lays_out => Err(refused_for(
            plan,
            &format!(
                "the source renamed column `{from}` to `{to}`, and `{fqtn}` is sorted, clustered or \
                 partitioned by `{from}`, which the warehouse does not rename"
            ),
            &laid_out_anew(plan, fqtn),
        )),
        Some(column) => {
            column.name.clone_from(to);
            Ok(true)
        }
        None => Ok(false),
    }
}

/// The refusal of a part written while another column had the name `column`, by a warehouse that reads a file's columns by name alone.
pub fn name_taken_over(column: &str) -> anyhow::Error {
    coded(
        codes::LOAD_RUN_NOT_LOADABLE,
        format!(
            "column `{column}` came to the source after another column gave up the name, and this \
             warehouse's load cannot tell the two apart in the parts written before. None of those \
             parts was loaded. An incremental export delivers its whole table again after `rivet \
             state reset` and a run. For a change stream: {RECOVER}"
        ),
    )
}

/// How the table of `plan` gets its columns under their names of now.
fn way_out(plan: &LoadPlan) -> String {
    match plan.mode {
        LoadMode::Cdc => RECOVER.to_string(),
        LoadMode::Full | LoadMode::Incremental => format!(
            "To deliver the whole table under its names of now, {}",
            remedy(plan.mode, &plan.export_name)
        ),
    }
}

/// How the table of `plan` gets its columns under their names of now when the loaded one is laid out by an older name, also of its key: none of its rows stays.
fn laid_out_anew(plan: &LoadPlan, fqtn: &str) -> String {
    match plan.mode {
        LoadMode::Cdc => way_out(plan),
        LoadMode::Full | LoadMode::Incremental => format!(
            "To go on, {}",
            whole_table_again(fqtn.trim_end_matches("__changes"), plan)
        ),
    }
}

/// The refusal of a rename the loaded tables cannot take, for the reason `why`.
fn refusal(plan: &LoadPlan, why: &str) -> anyhow::Error {
    refused_for(plan, why, &way_out(plan))
}

/// [`refusal`] with the way on `way`.
fn refused_for(plan: &LoadPlan, why: &str, way: &str) -> anyhow::Error {
    crate::load::refused(
        codes::LOAD_TARGET_OBJECT_CONFLICT,
        format!("`{}`: {why}. Nothing was written. {way}", plan.table),
    )
}

/// Give the loaded tables of `plan` the names `owed`, and rebuild the current-state view over them under `order` where there is one.
pub(crate) fn carry(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    owed: &[(String, String, String)],
    order: Option<&CompactOrder>,
) -> Result<()> {
    let Some(control) = loader.renames().filter(|_| !owed.is_empty()) else {
        return Ok(());
    };
    for (table, from, to) in owed {
        control.rename_column(table, from, to)?;
        eprintln!(
            "  `{}`: column `{from}` is now `{to}`, as in the source",
            loader.fqtn(table)
        );
    }
    match order {
        Some(order) if loader.object_kind(&plan.table)? == crate::load::ObjectKind::View => {
            let pk: Vec<&str> = plan.pk.iter().map(String::as_str).collect();
            loader.create_current_view(&plan.table, &pk, order)
        }
        Some(_) | None => Ok(()),
    }
}

/// The one group of `groups`; parts written under several sets of names make no single table.
pub(crate) fn only_group(table: &str, groups: Vec<PartGroup>) -> Result<Option<PartGroup>> {
    let mut groups = groups.into_iter();
    match (groups.next(), groups.next()) {
        (one, None) => Ok(one),
        (_, Some(_)) => Err(coded(
            codes::LOAD_RUN_NOT_LOADABLE,
            format!(
                "`{table}`: the parts of its whole-table pass name a column differently. Nothing \
                 was written. {RECOVER}"
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use crate::load::renamed::{PartGroup, only_group};

    fn group(uri: &str) -> PartGroup {
        PartGroup {
            uris: vec![uri.into()],
            specs: Vec::new(),
        }
    }

    /// The parts of one baseline hold their columns under one set of names, or the load stops.
    #[test]
    fn a_baseline_is_one_group_or_refused() {
        let one = only_group("t", vec![group("a")]).unwrap().unwrap();
        assert_eq!(one.uris, ["a"]);
        assert!(only_group("t", Vec::new()).unwrap().is_none());
        let two = only_group("t", vec![group("a"), group("b")]);
        let Err(refused) = two else {
            panic!("two groups make no single table")
        };
        crate::error::assert_coded(&refused, "RIVET_LOAD_RUN_NOT_LOADABLE", 5);
    }
}
