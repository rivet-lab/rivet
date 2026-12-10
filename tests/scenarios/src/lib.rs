//! Crash-boundary scenario bodies. A body sees a stand and its destination only through `Stand` and `Destination`; this crate has no dependency on a parquet reader, DuckDB or the rig, and clippy.toml refuses `std::fs` reads and `std::process::Command`.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeSet;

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

/// A write-cycle boundary the run is killed at.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Boundary {
    SourceRead,
    FileWrite,
    ManifestUpdate,
    CursorCommit,
}

impl Boundary {
    /// Every boundary a body is written for.
    pub const ALL: &'static [Boundary] = &[
        Boundary::SourceRead,
        Boundary::FileWrite,
        Boundary::ManifestUpdate,
        Boundary::CursorCommit,
    ];

    /// The `RIVET_TEST_PANIC_AT` value that fires this boundary.
    pub fn hook(self) -> &'static str {
        match self {
            Boundary::SourceRead => "after_source_read",
            Boundary::FileWrite => "after_file_write",
            Boundary::ManifestUpdate => "after_manifest_update",
            Boundary::CursorCommit => "after_cursor_commit",
        }
    }
}

impl Boundary {
    /// The guarantees the body of this boundary holds.
    pub fn guarantees(self) -> &'static [Guarantee] {
        match self {
            Boundary::SourceRead => AfterSourceRead::GUARANTEES,
            Boundary::FileWrite => AfterFileWrite::GUARANTEES,
            Boundary::ManifestUpdate => AfterManifestUpdate::GUARANTEES,
            Boundary::CursorCommit => AfterCursorCommit::GUARANTEES,
        }
    }

    /// Run the body of this boundary on a stand.
    pub fn grade<S: Stand>(self, stand: &mut S) {
        match self {
            Boundary::SourceRead => AfterSourceRead::check(stand),
            Boundary::FileWrite => AfterFileWrite::check(stand),
            Boundary::ManifestUpdate => AfterManifestUpdate::check(stand),
            Boundary::CursorCommit => AfterCursorCommit::check(stand),
        }
    }
}

/// What a second client reads at a destination: four scalars over the declared parts and every id on disk.
pub struct Delivered {
    declared: [i64; 4],
    physical: Vec<i64>,
}

impl Delivered {
    /// The read: `[rows, distinct ids, min id, max id]` over the declared parts, and one id per physical row.
    pub fn new(declared: [i64; 4], physical: Vec<i64>) -> Self {
        Self { declared, physical }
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
    /// Units a run works at once: the most parts a crash at one boundary can find on disk.
    fn in_flight(&self) -> usize {
        1
    }
    /// Whether the cursor-commit boundary is reached once per unit (a chunk or page) rather than once at the end of the run.
    fn commits_per_unit(&self) -> bool {
        false
    }
    /// Seed `rows` rows with ids 1..=`rows` and build the rig that exports them.
    fn seed(&mut self, rows: i64);
    /// Rows the source holds now, counted at the source.
    fn source_rows(&self) -> i64;
    /// Insert the ids `after + 1..=after + 3`, past the stored cursor.
    fn insert_late(&self, after: i64);
    /// Run rivet with the boundary's hook injected and assert it dies there.
    fn crash_at(&self, boundary: Boundary);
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

/// A boundary body and the guarantees it holds.
pub trait Scenario {
    const BOUNDARY: Boundary;
    const GUARANTEES: &'static [Guarantee];
    /// Crash at the boundary, recover, and grade the destination and the state.
    fn check<S: Stand>(stand: &mut S);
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

/// Killed after the source drained and before the writer finalised.
pub struct AfterSourceRead;

impl Scenario for AfterSourceRead {
    const BOUNDARY: Boundary = Boundary::SourceRead;
    const GUARANTEES: &'static [Guarantee] = &[
        Guarantee::NoRowSilentlySkipped,
        Guarantee::NoIncompleteFileAtTheDestination,
    ];

    /// No part, no manifest, no cursor, no success; recovery exports every row.
    fn check<S: Stand>(stand: &mut S) {
        let rows = seeded(stand, 10);
        stand.crash_at(Self::BOUNDARY);
        let dest = stand.destination();
        assert_eq!(dest.parts(), 0, "no part before the first write");
        assert_eq!(
            dest.manifest_files(),
            0,
            "no manifest file before the first write"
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
        got.assert_physical(rows, rows, "recovery after a pre-write crash");
    }
}

/// Killed after the part is on disk and before its manifest row.
pub struct AfterFileWrite;

impl Scenario for AfterFileWrite {
    const BOUNDARY: Boundary = Boundary::FileWrite;
    const GUARANTEES: &'static [Guarantee] = &[
        Guarantee::NoRowSilentlySkipped,
        Guarantee::NoIncompleteFileAtTheDestination,
        Guarantee::AtLeastOnceAtTheDestination,
        Guarantee::CursorAndManifestStayBehindACrashAfterTheWrite,
        Guarantee::ManifestDrivenRecovery,
    ];

    /// Part on disk, manifest and cursor absent, no success run; recovery re-exports at least once with no row lost and the manifest declares every id.
    fn check<S: Stand>(stand: &mut S) {
        let rows = seeded(stand, 8);
        stand.crash_at(Self::BOUNDARY);
        let dest = stand.destination();
        let orphans = dest.parts();
        assert!(
            (1..=stand.in_flight()).contains(&orphans),
            "a part per unit in flight on disk: {orphans} of at most {}",
            stand.in_flight()
        );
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
            orphans + parts,
            "the orphan parts stay beside the recovery's parts"
        );
        let got = stand.destination().delivered();
        got.assert_declared(
            rows,
            rows,
            "recovery must leave every source id at the destination",
        );
        got.assert_physical(
            rows,
            rows + stand.rows_in_first_parts(orphans, rows),
            "at-least-once: the orphans duplicate exactly the first parts",
        );
    }
}

/// Killed after the manifest row is durable and before the cursor moves.
pub struct AfterManifestUpdate;

impl Scenario for AfterManifestUpdate {
    const BOUNDARY: Boundary = Boundary::ManifestUpdate;
    const GUARANTEES: &'static [Guarantee] = &[
        Guarantee::NoRowSilentlySkipped,
        Guarantee::AtLeastOnceAtTheDestination,
        Guarantee::ManifestDurableBeforeStateAdvance,
    ];

    /// Part and manifest written, cursor not advanced; recovery re-exports the full source.
    fn check<S: Stand>(stand: &mut S) {
        let rows = seeded(stand, 7);
        stand.crash_at(Self::BOUNDARY);
        let orphans = stand.destination().parts();
        assert!(
            (1..=stand.in_flight()).contains(&orphans),
            "a part per unit in flight on disk: {orphans} of at most {}",
            stand.in_flight()
        );
        let durable = stand.manifest_rows();
        assert!(
            (1..=signed(orphans)).contains(&durable),
            "the manifest row is durable before the crash: {durable} rows for {orphans} parts"
        );
        assert_eq!(
            stand.cursor(),
            None,
            "the cursor must not advance past the manifest"
        );
        stand.recover();
        let parts = stand.parts_for(rows);
        assert_eq!(stand.manifest_rows(), durable + signed(parts));
        cursor_after_recovery(stand);
        assert_eq!(stand.destination().parts(), orphans + parts);
        let got = stand.destination().delivered();
        got.assert_declared(rows, rows, "recovery re-exports the full source");
        got.assert_physical(
            rows,
            rows + stand.rows_in_first_parts(orphans, rows),
            "at-least-once: the crashed parts are delivered again",
        );
    }
}

/// Killed after the cursor is committed.
pub struct AfterCursorCommit;

impl Scenario for AfterCursorCommit {
    const BOUNDARY: Boundary = Boundary::CursorCommit;
    const GUARANTEES: &'static [Guarantee] = &[
        Guarantee::NoRowSilentlySkipped,
        Guarantee::ManifestDrivenRecovery,
        Guarantee::ManifestDurableBeforeStateAdvance,
    ];

    /// Recovery keeps the cursor and exports only what is past it, or the full source where no cursor is kept; rows added past it are then reachable through the success manifests.
    fn check<S: Stand>(stand: &mut S) {
        let rows = seeded(stand, 7);
        stand.crash_at(Self::BOUNDARY);
        let written = stand.destination().parts();
        if stand.commits_per_unit() {
            assert!(
                (1..=stand.in_flight()).contains(&written),
                "a part per unit committed before the crash: {written} of at most {}",
                stand.in_flight()
            );
        } else {
            assert_eq!(written, stand.parts_for(rows));
        }
        assert_eq!(stand.manifest_rows(), signed(written));
        let after_crash = cursor_after_recovery(stand);
        stand.recover();
        let written_rows = stand.rows_in_first_parts(written, rows);
        let (expected_parts, expected_rows) = if stand.tracks_cursor() {
            (written, rows)
        } else {
            (written + stand.parts_for(rows), rows + written_rows)
        };
        assert_eq!(
            stand.destination().parts(),
            expected_parts,
            "a cursor past the write: recovery exports nothing new; no cursor kept: it re-exports the full source"
        );
        assert_eq!(cursor_after_recovery(stand), after_crash);
        stand.destination().delivered().assert_physical(
            rows,
            expected_rows,
            "recovery after the cursor commit",
        );
        let before_late = stand.destination().delivered().declared_rows();
        stand.insert_late(rows);
        assert_eq!(
            stand.source_rows(),
            rows + 3,
            "the late rows reach the source"
        );
        stand.recover();
        let delivered_again = if stand.tracks_cursor() { 3 } else { rows + 3 };
        stand.destination().delivered().assert_declared(
            before_late + delivered_again,
            rows + 3,
            "every row must be reachable via a Success manifest",
        );
    }
}

#[cfg(test)]
mod model;
