//! Crash-boundary scenario bodies, one per `UnitPhase` the product declares. A body sees a stand and its destination only through `Stand` and `Destination`; this crate depends on rivet for the phase axis only, not on a parquet reader, DuckDB or the rig, and clippy.toml refuses `std::fs` reads and `std::process::Command`.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeSet;

pub use rivet::pipeline::UnitPhase;

/// A delivery guarantee a boundary body holds; the ledgers cite these ids and an offline guard resolves them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Guarantee {
    NoRowSilentlySkipped,
    NoIncompleteFileAtTheDestination,
    AtLeastOnceAtTheDestination,
    CursorAndManifestStayBehindACrashAfterTheWrite,
    ManifestDrivenRecovery,
    ManifestDurableBeforeStateAdvance,
}

/// One delivered row's key and its non-key value.
pub type Row = (i64, String);

/// What a second client reads at a destination: four scalars over the declared parts, their `(id, value)` rows and every id on disk.
pub struct Delivered {
    declared: [i64; 4],
    values: Vec<Row>,
    physical: Vec<i64>,
}

impl Delivered {
    /// The read: `[rows, distinct ids, min id, max id]` over the declared parts, their `(id, value)` rows, and one id per physical row.
    pub fn new(declared: [i64; 4], values: Vec<Row>, physical: Vec<i64>) -> Self {
        Self {
            declared,
            values,
            physical,
        }
    }

    /// The declared parts hold exactly the `(id, value)` rows the source holds, each value as the source stores it.
    pub fn assert_values(&self, source: &[Row], what: &str) {
        let got: BTreeSet<&Row> = self.values.iter().collect();
        let want: BTreeSet<&Row> = source.iter().collect();
        assert_eq!(
            got, want,
            "{what}: (id, value) rows of the declared parts against the source"
        );
    }

    /// Rows in the declared parts.
    pub fn declared_rows(&self) -> i64 {
        self.declared[0]
    }

    /// The declared parts hold `rows` rows of exactly the ids 1..=`ids`.
    pub fn assert_declared(&self, rows: i64, ids: i64, what: &str) {
        assert_eq!(
            self.declared,
            [rows, ids, 1, ids],
            "{what}: [rows, distinct ids, min id, max id] over the manifest-declared parts"
        );
    }

    /// Every part on disk, orphans included, holds exactly the ids 1..=`ids` and `rows` rows in all.
    pub fn assert_physical(&self, ids: i64, rows: i64, what: &str) {
        let got: BTreeSet<i64> = self.physical.iter().copied().collect();
        assert_eq!(
            got,
            (1..=ids).collect::<BTreeSet<i64>>(),
            "{what}: ids on disk"
        );
        assert_eq!(
            i64::try_from(self.physical.len()).unwrap_or(i64::MAX),
            rows,
            "{what}: physical rows on disk"
        );
    }
}

/// The destination of a cell, the only place a body reads delivered data from.
pub trait Destination {
    /// Parts (parquet files) on disk, orphans included.
    fn parts(&self) -> usize;
    /// Manifest (`.json`) files on disk.
    fn manifest_files(&self) -> usize;
    /// What DuckDB reads; panics when the manifests claim another row count than the declared parts hold.
    fn delivered(&self) -> Delivered;
}

/// One engine's cell: a seeded source, a rig that exports it, and the state the run leaves.
pub trait Stand {
    type Dest: Destination;
    /// Whether an incremental run stores a cursor the body can assert on.
    fn tracks_cursor(&self) -> bool;
    /// Rows per page where the engine exports by pages, or per chunk where it exports by key ranges.
    fn page_size(&self) -> Option<i64>;
    /// The most parts a crash at one phase can find on disk: the units in flight, or every unit where the workers finish before the run's own phase.
    fn in_flight(&self) -> usize {
        1
    }
    /// Manifest files a run that dies before its first write still leaves: a parallel chunked run writes its failed workers' record under a stamped name and as `manifest.json`.
    fn failed_run_manifest_files(&self) -> usize {
        0
    }
    /// Whether the next run removes the parts a dead run left outside every manifest (a `mode: full` single-stream run does; incremental, range and keyset runs keep them).
    fn removes_dead_parts(&self) -> bool {
        !self.tracks_cursor() && self.page_size().is_none()
    }
    /// Seed `rows` rows with ids 1..=`rows` and build the rig that exports them.
    fn seed(&mut self, rows: i64);
    /// Rows the source holds now, counted at the source.
    fn source_rows(&self) -> i64;
    /// Every `(id, value)` row the source holds now, read through the engine's own client.
    fn source_values(&self) -> Vec<Row>;
    /// Insert the ids `after + 1..=after + 3`, past the stored cursor.
    fn insert_late(&self, after: i64);
    /// Run rivet with the phase's hook injected and assert it dies there.
    fn crash_at(&self, phase: UnitPhase);
    /// A recovery run with no injected hook; it must succeed.
    fn recover(&self);
    /// Parts one full export of `rows` rows writes.
    fn parts_for(&self, rows: i64) -> usize;
    /// Rows the first `parts` parts of a `rows`-row export hold.
    fn rows_in_first_parts(&self, parts: usize, rows: i64) -> i64 {
        match self.page_size() {
            Some(page) => rows.min(page.saturating_mul(signed(parts))),
            None => rows,
        }
    }
    /// File-log rows the state holds for the export.
    fn manifest_rows(&self) -> i64;
    /// Statuses of the export's runs, oldest first.
    fn run_statuses(&self) -> Vec<String>;
    /// The cursor the state stores for the export.
    fn cursor(&self) -> Option<String>;
    /// The destination under the rig's out dir.
    fn destination(&self) -> Self::Dest;
}

/// The guarantees the body of `phase` holds; the ledger row `batch_crash_<hook>` pins the same list.
pub fn guarantees(phase: UnitPhase) -> &'static [Guarantee] {
    match phase {
        UnitPhase::SourceRead => &[
            Guarantee::NoRowSilentlySkipped,
            Guarantee::NoIncompleteFileAtTheDestination,
        ],
        UnitPhase::FileWrite => &[
            Guarantee::NoRowSilentlySkipped,
            Guarantee::NoIncompleteFileAtTheDestination,
            Guarantee::AtLeastOnceAtTheDestination,
            Guarantee::CursorAndManifestStayBehindACrashAfterTheWrite,
            Guarantee::ManifestDrivenRecovery,
        ],
        UnitPhase::ManifestUpdate => &[
            Guarantee::NoRowSilentlySkipped,
            Guarantee::AtLeastOnceAtTheDestination,
            Guarantee::ManifestDurableBeforeStateAdvance,
        ],
        UnitPhase::CursorCommit => &[
            Guarantee::NoRowSilentlySkipped,
            Guarantee::ManifestDrivenRecovery,
            Guarantee::ManifestDurableBeforeStateAdvance,
        ],
    }
}

/// Crash at `phase`, recover, and grade the destination and the state with the phase's body.
pub fn grade<S: Stand>(phase: UnitPhase, stand: &mut S) {
    match phase {
        UnitPhase::SourceRead => after_source_read(stand),
        UnitPhase::FileWrite => after_file_write(stand),
        UnitPhase::ManifestUpdate => after_manifest_update(stand),
        UnitPhase::CursorCommit => after_cursor_commit(stand),
    }
}

/// Seed `rows` rows, count them at the source, and refuse a fixture too small for the page loop a mutant of it hides in.
fn seeded<S: Stand>(stand: &mut S, rows: i64) -> i64 {
    stand.seed(rows);
    let counted = stand.source_rows();
    assert_eq!(counted, rows, "the source holds the rows that were seeded");
    if let Some(page) = stand.page_size() {
        assert!(
            counted > 2 * page,
            "{counted} seeded rows are not more than two pages of {page}: a loop that stops after its first page would pass"
        );
    }
    counted
}

/// No run is recorded successful and the cursor has not moved.
fn assert_state_untouched<S: Stand>(stand: &S) {
    assert_eq!(stand.cursor(), None, "the cursor must not advance");
    let runs = stand.run_statuses();
    assert!(
        !runs.iter().any(|s| s == "success"),
        "no run may be recorded successful: {runs:?}"
    );
}

/// The stored cursor, asserted only where the engine tracks one.
fn cursor_after_recovery<S: Stand>(stand: &S) -> Option<String> {
    let cursor = stand.cursor();
    if stand.tracks_cursor() {
        assert!(cursor.is_some(), "the cursor must be stored");
    }
    cursor
}

/// A part or row count as the signed type the state returns.
fn signed(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Killed after the source drained and before the writer finalised: no part, no manifest, no cursor, no success; recovery exports every row.
fn after_source_read<S: Stand>(stand: &mut S) {
    let rows = seeded(stand, 10);
    stand.crash_at(UnitPhase::SourceRead);
    let dest = stand.destination();
    assert_eq!(dest.parts(), 0, "no part before the first write");
    assert_eq!(
        dest.manifest_files(),
        stand.failed_run_manifest_files(),
        "no manifest file before the first write, but the failed run's own"
    );
    assert_eq!(
        stand.manifest_rows(),
        0,
        "no manifest row before the first write"
    );
    assert_state_untouched(stand);
    stand.recover();
    let parts = stand.parts_for(rows);
    assert_eq!(stand.destination().parts(), parts);
    assert_eq!(stand.manifest_rows(), signed(parts));
    cursor_after_recovery(stand);
    let got = stand.destination().delivered();
    got.assert_declared(rows, rows, "recovery after a pre-write crash");
    got.assert_values(&stand.source_values(), "recovery after a pre-write crash");
    got.assert_physical(rows, rows, "recovery after a pre-write crash");
}

/// The parts and rows the `found` parts a crash left beside the recovery: none where the run removes dead parts.
fn orphans<S: Stand>(stand: &S, found: usize, rows: i64) -> (usize, i64) {
    if stand.removes_dead_parts() {
        (0, 0)
    } else {
        (found, stand.rows_in_first_parts(found, rows))
    }
}

/// The parts a crash left on disk, at least one and at most the units the stand has in flight.
fn found_on_disk<S: Stand>(stand: &S) -> usize {
    let found = stand.destination().parts();
    assert!(
        (1..=stand.in_flight()).contains(&found),
        "a part per unit in flight on disk: {found} of at most {}",
        stand.in_flight()
    );
    found
}

/// Killed after the part is on disk and before its manifest row: part on disk, manifest and cursor absent, no success run; recovery re-exports at least once with no row lost and the manifest declares every id.
fn after_file_write<S: Stand>(stand: &mut S) {
    let rows = seeded(stand, 8);
    stand.crash_at(UnitPhase::FileWrite);
    let found = found_on_disk(stand);
    let dest = stand.destination();
    assert_eq!(
        dest.manifest_files(),
        0,
        "after_file_write must leave no manifest file"
    );
    assert_eq!(
        stand.manifest_rows(),
        0,
        "after_file_write must leave no manifest row"
    );
    assert_state_untouched(stand);
    stand.recover();
    let parts = stand.parts_for(rows);
    assert_eq!(stand.manifest_rows(), signed(parts));
    cursor_after_recovery(stand);
    assert_eq!(
        stand.destination().parts(),
        parts + orphans(stand, found, rows).0,
        "the orphan parts stay beside the recovery's parts unless the run removes dead parts"
    );
    let got = stand.destination().delivered();
    got.assert_declared(
        rows,
        rows,
        "recovery must leave every source id at the destination",
    );
    got.assert_values(
        &stand.source_values(),
        "recovery must leave every source value at the destination",
    );
    got.assert_physical(
        rows,
        rows + orphans(stand, found, rows).1,
        "at-least-once: the orphans duplicate exactly the first parts, or are gone",
    );
}

/// Killed after the manifest row is durable and before the cursor moves: part and manifest written, cursor not advanced; recovery re-exports the full source.
fn after_manifest_update<S: Stand>(stand: &mut S) {
    let rows = seeded(stand, 7);
    stand.crash_at(UnitPhase::ManifestUpdate);
    let found = found_on_disk(stand);
    let durable = stand.manifest_rows();
    assert!(
        (1..=signed(found)).contains(&durable),
        "the manifest row is durable before the crash: {durable} rows for {found} parts"
    );
    assert_eq!(
        stand.cursor(),
        None,
        "the cursor must not advance past the manifest"
    );
    stand.recover();
    let parts = stand.parts_for(rows);
    assert_eq!(
        stand.manifest_rows(),
        signed(parts)
            + if stand.removes_dead_parts() {
                0
            } else {
                durable
            },
        "the dead run's file-log rows stay unless its parts were removed"
    );
    cursor_after_recovery(stand);
    assert_eq!(
        stand.destination().parts(),
        parts + orphans(stand, found, rows).0
    );
    let got = stand.destination().delivered();
    got.assert_declared(rows, rows, "recovery re-exports the full source");
    got.assert_values(&stand.source_values(), "recovery re-exports every value");
    got.assert_physical(
        rows,
        rows + orphans(stand, found, rows).1,
        "at-least-once: the crashed parts are delivered again, or were removed",
    );
}

/// Killed after the cursor is committed: recovery keeps the cursor and exports only what is past it, or the full source where no cursor is kept; rows added past it are then reachable through the success manifests.
fn after_cursor_commit<S: Stand>(stand: &mut S) {
    let rows = seeded(stand, 7);
    stand.crash_at(UnitPhase::CursorCommit);
    let written = stand.parts_for(rows);
    assert_eq!(stand.destination().parts(), written);
    assert_eq!(stand.manifest_rows(), signed(written));
    let after_crash = cursor_after_recovery(stand);
    stand.recover();
    let (expected_parts, expected_rows) = if stand.tracks_cursor() {
        (written, rows)
    } else {
        (2 * written, 2 * rows)
    };
    assert_eq!(
        stand.destination().parts(),
        expected_parts,
        "a cursor past the write: recovery exports nothing new; no cursor kept: it re-exports the full source"
    );
    assert_eq!(cursor_after_recovery(stand), after_crash);
    let got = stand.destination().delivered();
    got.assert_values(&stand.source_values(), "recovery after the cursor commit");
    got.assert_physical(rows, expected_rows, "recovery after the cursor commit");
    let before_late = got.declared_rows();
    stand.insert_late(rows);
    assert_eq!(
        stand.source_rows(),
        rows + 3,
        "the late rows reach the source"
    );
    stand.recover();
    let delivered_again = if stand.tracks_cursor() { 3 } else { rows + 3 };
    let got = stand.destination().delivered();
    got.assert_declared(
        before_late + delivered_again,
        rows + 3,
        "every row must be reachable via a Success manifest",
    );
    got.assert_values(&stand.source_values(), "every late value is delivered");
}

#[cfg(test)]
mod model;
