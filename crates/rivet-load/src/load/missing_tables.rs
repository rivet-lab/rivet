//! The stop for a warehouse table that is gone while the runs to load hold only what changed since.

use crate::error::Result;
use crate::load::older_copy::{Before, older_copy_note};
use crate::load::orchestrate::is_baseline_leg;
use crate::load::plan::{LoadMode, LoadPlan};
use crate::load::{ObjectKind, TargetLoader, before_write, refused};
use crate::manifest::ReadStart;
use crate::state::{DeliveredRun, HeldRows, StateStore, TargetTable};

/// A run manifest under its bucket path.
type Keyed = (String, crate::manifest::RunManifest);

/// The objects a load of one table writes, as the warehouse holds them now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    pub table: ObjectKind,
    pub changes: ObjectKind,
}

/// Whether `m` read the whole table: an incremental run without a lower bound, or a keyset run from the first key.
pub(crate) fn is_whole_pass(m: &crate::manifest::RunManifest) -> bool {
    m.read_start() == ReadStart::FirstKey
}

/// Whether `runs` deliver the whole table again: an incremental run from the start, or a baseline leg of a stream.
pub(crate) fn delivers_the_whole_table(mode: LoadMode, runs: &[Keyed]) -> bool {
    match mode {
        LoadMode::Full => true,
        LoadMode::Incremental => runs.iter().any(|(_, m)| is_whole_pass(m)),
        LoadMode::Cdc => runs.iter().any(|(_, m)| is_baseline_leg(m)),
    }
}

/// What is known of the rows before `runs`, none of which is known to have read the whole table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EarlierRows {
    Missed,
    NotKnown,
    NoneMissed,
}

/// Where the run of `m` began; a start its manifest does not tell is looked for among the ends of the runs `state` recorded before it.
fn read_start_of(m: &crate::manifest::RunManifest, state: &StateStore) -> Result<ReadStart> {
    let read = m.source.extraction.as_ref();
    let low = read.and_then(|e| e.cursor_low.as_deref());
    match (m.read_start(), low) {
        (ReadStart::NotRecorded, Some(low)) => {
            let ended_there = state
                .metrics()
                .earlier_run_ended_at(&m.export_name, &m.run_id, low);
            Ok(match before_write(ended_there)? {
                true => ReadStart::PastAnEarlierRun,
                false => ReadStart::NotRecorded,
            })
        }
        (start, _) => Ok(start),
    }
}

/// Whether `runs` start after the rows of an earlier run; an unrecorded start of a run with rows is `NotKnown`.
fn rows_before(mode: LoadMode, runs: &[Keyed], state: &StateStore) -> Result<EarlierRows> {
    let mut known = EarlierRows::NoneMissed;
    if mode != LoadMode::Incremental {
        return Ok(known);
    }
    for (_, m) in runs {
        match read_start_of(m, state)? {
            ReadStart::PastAnEarlierRun => {
                return Ok(seeded!(
                    "first-load-of-a-tail-alone",
                    EarlierRows::NoneMissed,
                    EarlierRows::Missed
                ));
            }
            ReadStart::NotRecorded if m.row_count > 0 && reads_by_key(m) => {
                known = EarlierRows::NotKnown;
            }
            ReadStart::NotRecorded | ReadStart::FirstKey => {}
        }
    }
    Ok(known)
}

/// Whether the run of `m` paged its table by key.
fn reads_by_key(m: &crate::manifest::RunManifest) -> bool {
    let read = m.source.extraction.as_ref();
    read.is_some_and(|e| e.strategy == "keyset")
}

/// The delivered runs this load does not read again.
fn not_read_again(delivered: Vec<DeliveredRun>, runs: &[Keyed]) -> Vec<DeliveredRun> {
    delivered
        .into_iter()
        .filter(|d| !runs.iter().any(|(_, m)| m.run_id == d.run_id))
        .collect()
}

/// Whether the warehouse lost the rows `earlier` runs delivered; a base is missed only where an export leg built one.
pub(crate) fn rows_are_gone(base_and_buffer: bool, held: Held, earlier: &[DeliveredRun]) -> bool {
    let no_table = match held.table {
        ObjectKind::Absent => true,
        ObjectKind::View => !base_and_buffer,
        ObjectKind::Table | ObjectKind::Other => false,
    };
    let had_a_base = base_and_buffer && earlier.iter().any(|r| r.export_leg);
    let no_other_home = had_a_base || held.changes == ObjectKind::Absent;
    no_table && no_other_home && earlier.iter().any(|r| r.carried_rows)
}

/// How an export loaded in `mode` delivers its whole table again.
pub(crate) fn remedy(mode: LoadMode, export: &str) -> String {
    match mode {
        LoadMode::Full | LoadMode::Incremental => format!(
            "run `rivet state reset -c <config> --export {export}`, then `rivet run`, then \
             `rivet load`"
        ),
        LoadMode::Cdc => "set a new `destination.prefix` for this export, not one inside the old \
             prefix, then `rivet run`, then `rivet load`: the run takes a new baseline where the \
             export has `cdc.backfill:` or `cdc.initial: snapshot`; a stream without one delivers \
             only the changes that run and the later ones read"
            .to_string(),
    }
}

/// How the whole table `fqtn` is delivered again from nothing, as a refusal names it.
pub(crate) fn whole_table_again(fqtn: &str, plan: &LoadPlan) -> String {
    let first = match plan.mode {
        LoadMode::Full | LoadMode::Incremental => {
            "set a new `destination.prefix` for this export, not one inside the old prefix, then"
        }
        LoadMode::Cdc => {
            "give the export `cdc.initial: snapshot` if it has neither that nor `cdc.backfill:`, \
             then"
        }
    };
    format!(
        "drop `{fqtn}__changes` and `{fqtn}` where they exist and deliver the whole table again: \
         {first} {}",
        remedy(plan.mode, &plan.export_name)
    )
}

/// The refusal text: the missing name, what this load would have left out, and both ways on.
pub(crate) fn missing_table_refusal(
    missing: &str,
    earlier: usize,
    mode: LoadMode,
    export: &str,
) -> String {
    format!(
        "`{missing}` does not exist in the warehouse, although {earlier} run(s) of this export \
         were loaded before and their files are not read again: this load would leave a table \
         without the rows they delivered. Nothing was written. If the table was renamed or \
         `load:` names another database by mistake, put that back and load again. To deliver \
         the whole table again, {}",
        remedy(mode, export)
    )
}

/// The refusal of a first load on record whose runs start after rows this state has no load of.
pub(crate) fn first_load_misses_earlier_rows(
    missing: &str,
    mode: LoadMode,
    export: &str,
) -> String {
    format!(
        "`{missing}` does not exist in the warehouse, and every run to load holds only what \
         changed since an earlier run of this export. This state records no load of that earlier \
         run and its files are not under the prefix: this load would leave a table without the \
         rows it delivered. That happens when the state was put back from an older copy after a \
         load with `cleanup_source: true`, and when the staged files were deleted before their \
         load. Nothing was written. To deliver the whole table again, {}",
        remedy(mode, export)
    )
}

/// The note of a first load whose runs do not say whether they read the table from its first key.
pub(crate) fn start_not_known_note(missing: &str, mode: LoadMode, export: &str) -> String {
    format!(
        "`{missing}` is created from runs of an older rivet that do not record whether they read \
         the table from its first key. If rows of an earlier run are missing from it, {}",
        remedy(mode, export)
    )
}

/// The refusal of changes that have no base: the missing name, and how the export gets one.
pub(crate) fn changes_without_a_base_refusal(base: &str, mode: LoadMode, export: &str) -> String {
    let way_on = match mode {
        LoadMode::Full | LoadMode::Incremental => {
            format!("To deliver the whole table, {}", remedy(mode, export))
        }
        LoadMode::Cdc => "If a baseline of this stream is still being exported, load again once \
             it is done. A stream without one needs `cdc.backfill:` or `cdc.initial: snapshot` to \
             build the base: add it, set a new `destination.prefix` for this export, not one \
             inside the old prefix, then `rivet run`, then `rivet load`. To keep only the \
             changes, write `load.layout: log_view` and load again"
            .to_string(),
    };
    format!(
        "`{base}` does not exist in the warehouse, and none of the runs to load is known to have \
         read the whole table: their rows would stay in the buffer with no base for `rivet \
         compact` to merge them into. Nothing was written. {way_on}"
    )
}

/// Refuse a load of changes alone where no base exists for `rivet compact` to merge them into.
pub(crate) fn refuse_changes_without_a_base(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
) -> Result<()> {
    let kind = before_write(loader.object_kind(&plan.table))?;
    if seeded!(
        "changes-buffered-without-a-base",
        false,
        kind == ObjectKind::Absent
    ) {
        return Err(refused(
            crate::error::codes::LOAD_TARGET_MISSING,
            changes_without_a_base_refusal(&loader.fqtn(&plan.table), plan.mode, &plan.export_name),
        ));
    }
    Ok(())
}

/// The note for a table that is there and holds no row.
pub(crate) fn emptied_table_note(fqtn: &str, mode: LoadMode, export: &str) -> String {
    format!(
        "`{fqtn}` holds no rows, although earlier runs of this export delivered some: this load \
         adds only what changed since. If the table was not emptied on purpose, {}",
        remedy(mode, export)
    )
}

/// What is known of the tables a load adds to, before it writes.
#[derive(Debug, Default)]
pub struct Found {
    /// What the operator is warned of.
    pub note: Option<String>,
    /// What the table that later loads are compared with holds.
    pub held: Option<Before>,
}

impl Found {
    /// Nothing but a `note`.
    fn only(note: String) -> Self {
        Self {
            note: Some(note),
            held: None,
        }
    }
}

/// A table under its name with what it holds, unset where it could not be counted.
type Counted<'a> = (&'a str, Option<HeldRows>);

/// The tables among `names`, up to the first that holds rows or could not be counted.
fn count<'a>(loader: &dyn TargetLoader, names: [(&'a str, ObjectKind); 2]) -> Vec<Counted<'a>> {
    let mut counted = Vec::new();
    for (name, kind) in names {
        if kind != ObjectKind::Table {
            continue;
        }
        let held = loader.held_rows(name).ok();
        let is_empty = held.as_ref().is_some_and(|h| h.rows == 0);
        counted.push((name, held));
        if !is_empty {
            break;
        }
    }
    counted
}

/// Count the tables `names` the load adds to, and warn of emptied ones and of one that is not what the last load `left`.
fn compare(
    plan: &LoadPlan,
    loader: &dyn TargetLoader,
    names: [(&str, ObjectKind); 2],
    left: Option<&HeldRows>,
) -> Found {
    let counted = count(loader, names);
    let is_empty = |(_, held): &Counted<'_>| held.as_ref().is_some_and(|h| h.rows == 0);
    let emptied = !counted.is_empty() && counted.iter().all(is_empty);
    let buffered = plan.layout.compacts();
    let first = counted.into_iter().next();
    let told = first
        .filter(|(name, _)| loader.merges().is_none() && (!buffered || *name == plan.table))
        .and_then(|(name, held)| held.map(|held| (name, held)));
    let note = if emptied {
        let fqtn = loader.fqtn(&plan.table);
        Some(emptied_table_note(&fqtn, plan.mode, &plan.export_name))
    } else {
        told.as_ref()
            .zip(left)
            .and_then(|((name, now), left)| older_copy_note(&loader.fqtn(name), plan, left, now))
    };
    let held = told.map(|(_, held)| Before {
        held,
        grows: !buffered,
    });
    Found { note, held }
}

/// Refuse a load whose table is gone when `runs` carry only what changed since; a table that is emptied, or not what its last load left, gets a note.
pub fn refuse_missing_table(
    plan: &LoadPlan,
    state: &StateStore,
    loader: &dyn TargetLoader,
    runs: &[Keyed],
) -> Result<Found> {
    if delivers_the_whole_table(plan.mode, runs) {
        return Ok(Found::default());
    }
    let target = TargetTable::new(loader.server(), loader.fqtn(&plan.table));
    let delivered = state
        .loads()
        .delivered_into(&plan.table, &plan.gcs_prefix, &target);
    let (delivered, left) = before_write(delivered)?;
    let earlier = not_read_again(delivered, runs);
    let on_record = earlier.iter().any(|r| r.carried_rows);
    let before = match on_record {
        true => EarlierRows::Missed,
        false => rows_before(plan.mode, runs, state)?,
    };
    if before == EarlierRows::NoneMissed {
        return Ok(Found::default());
    }
    let changes = format!("{}__changes", plan.table);
    let held = Held {
        table: before_write(loader.object_kind(&plan.table))?,
        changes: before_write(loader.object_kind(&changes))?,
    };
    if !on_record {
        if held.table != ObjectKind::Absent || held.changes != ObjectKind::Absent {
            return Ok(Found::default());
        }
        if before == EarlierRows::NotKnown {
            let missing = loader.fqtn(&plan.table);
            return Ok(Found::only(start_not_known_note(
                &missing,
                plan.mode,
                &plan.export_name,
            )));
        }
        return Err(refused(
            crate::error::codes::LOAD_TARGET_MISSING,
            first_load_misses_earlier_rows(&loader.fqtn(&plan.table), plan.mode, &plan.export_name),
        ));
    }
    if seeded!(
        "load-into-a-missing-table",
        false,
        rows_are_gone(plan.layout.compacts(), held, &earlier)
    ) {
        let missing = match held.table {
            ObjectKind::Absent => &plan.table,
            ObjectKind::Table | ObjectKind::View | ObjectKind::Other => &changes,
        };
        return Err(refused(
            crate::error::codes::LOAD_TARGET_MISSING,
            missing_table_refusal(
                &loader.fqtn(missing),
                earlier.len(),
                plan.mode,
                &plan.export_name,
            ),
        ));
    }
    if runs.is_empty() {
        return Ok(Found::default());
    }
    let names = [(plan.table.as_str(), held.table), (&changes, held.changes)];
    Ok(compare(plan, loader, names, left.as_ref()))
}

#[cfg(test)]
mod tests {
    use crate::load::ObjectKind;
    use crate::load::missing_tables::first_load_misses_earlier_rows;
    use crate::load::missing_tables::{
        Held, emptied_table_note, missing_table_refusal, rows_are_gone,
    };
    use crate::load::plan::LoadMode;
    use crate::state::DeliveredRun;
    use ObjectKind::{Absent, Other, Table, View};

    fn run(export_leg: bool, carried_rows: bool) -> DeliveredRun {
        DeliveredRun {
            run_id: "r".into(),
            export_leg,
            carried_rows,
        }
    }

    /// Every pair of kinds under both layouts: only a missing table, or a view whose log is missing, has lost its rows.
    #[test]
    fn rows_are_gone_only_where_no_object_can_hold_them() {
        let kinds = [Absent, Table, View, Other];
        let gone = |base_and_buffer: bool| -> Vec<(ObjectKind, ObjectKind)> {
            let pairs = kinds
                .iter()
                .flat_map(|t| kinds.iter().map(move |c| (*t, *c)));
            pairs
                .filter(|(table, changes)| {
                    let held = Held {
                        table: *table,
                        changes: *changes,
                    };
                    rows_are_gone(base_and_buffer, held, &[run(true, true)])
                })
                .collect()
        };
        assert_eq!(gone(false), [(Absent, Absent), (View, Absent)]);
        assert_eq!(
            gone(true),
            [
                (Absent, Absent),
                (Absent, Table),
                (Absent, View),
                (Absent, Other)
            ]
        );
    }

    /// Runs that carried no row lose nothing, and a base is not missed where only a change stream was ever loaded.
    #[test]
    fn a_table_is_not_missed_when_nothing_could_have_been_in_it() {
        let held = Held {
            table: Absent,
            changes: Absent,
        };
        for (base_and_buffer, earlier, gone) in [
            (false, vec![], false),
            (false, vec![run(true, false)], false),
            (false, vec![run(false, true)], true),
            (true, vec![run(true, false)], false),
            (true, vec![run(false, true)], true),
            (true, vec![run(true, false), run(false, true)], true),
        ] {
            assert_eq!(
                rows_are_gone(base_and_buffer, held, &earlier),
                gone,
                "base_and_buffer={base_and_buffer} {earlier:?}"
            );
        }
    }

    /// The refusal and the note name the object, and the way to deliver the whole table again that fits the mode.
    #[test]
    fn the_texts_name_the_object_and_the_remedy_of_the_mode() {
        let batch = "run `rivet state reset -c <config> --export orders`, then `rivet run`, then \
                     `rivet load`";
        let stream = "set a new `destination.prefix` for this export, not one inside the old prefix, then `rivet run`";
        for (mode, remedy) in [(LoadMode::Incremental, batch), (LoadMode::Cdc, stream)] {
            let refusal = missing_table_refusal("db.orders", 2, mode, "orders");
            assert!(
                refusal
                    .starts_with("`db.orders` does not exist in the warehouse, although 2 run(s)")
                    && refusal.contains("Nothing was written")
                    && refusal.contains(remedy),
                "{refusal}"
            );
            let first = first_load_misses_earlier_rows("db.orders", mode, "orders");
            assert!(
                first.starts_with("`db.orders` does not exist in the warehouse, and every run")
                    && first.contains("put back from an older copy")
                    && first.contains("Nothing was written")
                    && first.contains(remedy),
                "{first}"
            );
            let note = emptied_table_note("db.orders", mode, "orders");
            assert!(
                note.starts_with("`db.orders` holds no rows") && note.contains(remedy),
                "{note}"
            );
        }
    }
}
