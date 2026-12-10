//! A model stand the four bodies run against, honest and with one fault at a time; a body that does not fail on its fault grades nothing.

use super::*;
use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    None,
    StrayEmptyPart,
    ExtraRowInOrphan,
}

struct Part {
    ids: Vec<i64>,
    declared: bool,
}

struct Model {
    page: Option<i64>,
    tracks: bool,
    fault: Fault,
    source: Cell<i64>,
    parts: RefCell<Vec<Part>>,
    manifest: Cell<i64>,
    manifest_files: Cell<usize>,
    cursor: Cell<Option<i64>>,
    runs: RefCell<Vec<String>>,
}

struct ModelDest {
    parts: usize,
    manifest_files: usize,
    declared: [i64; 4],
    physical: Vec<i64>,
}

impl Destination for ModelDest {
    fn parts(&self) -> usize {
        self.parts
    }
    fn manifest_files(&self) -> usize {
        self.manifest_files
    }
    fn delivered(&self) -> Delivered {
        Delivered::new(self.declared, self.physical.clone())
    }
}

impl Model {
    fn new(tracks: bool, page: Option<i64>, fault: Fault) -> Self {
        Self {
            page,
            tracks,
            fault,
            source: Cell::new(0),
            parts: RefCell::new(Vec::new()),
            manifest: Cell::new(0),
            manifest_files: Cell::new(0),
            cursor: Cell::new(None),
            runs: RefCell::new(Vec::new()),
        }
    }

    /// Write the ids `from..=to` as parts of one page each; returns how many parts it wrote, at most `limit`.
    fn export(&self, from: i64, to: i64, declared: bool, limit: usize) -> usize {
        let step = self.page.unwrap_or(i64::MAX);
        let mut start = from;
        let mut written = 0;
        while start <= to && written < limit {
            let end = start.saturating_add(step - 1).min(to);
            self.parts.borrow_mut().push(Part {
                ids: (start..=end).collect(),
                declared,
            });
            written += 1;
            start = end + 1;
        }
        written
    }
}

impl Stand for Model {
    type Dest = ModelDest;

    fn tracks_cursor(&self) -> bool {
        self.tracks
    }
    fn page_size(&self) -> Option<i64> {
        self.page
    }
    fn seed(&mut self, rows: i64) {
        self.source.set(rows);
    }
    fn source_rows(&self) -> i64 {
        self.source.get()
    }
    fn insert_late(&self, after: i64) {
        self.source.set(after + 3);
    }
    fn crash_at(&self, boundary: Boundary) {
        let to = self.source.get();
        match boundary {
            Boundary::SourceRead => {}
            Boundary::FileWrite => {
                self.export(1, to, false, 1);
            }
            Boundary::ManifestUpdate => {
                self.export(1, to, false, 1);
                self.manifest.set(self.manifest.get() + 1);
            }
            Boundary::CursorCommit => {
                let written = self.export(1, to, true, usize::MAX);
                self.manifest.set(self.manifest.get() + signed(written));
                self.manifest_files.set(self.manifest_files.get() + 1);
                self.cursor.set(self.tracks.then_some(to));
            }
        }
        self.runs.borrow_mut().push("failed".to_string());
    }
    fn recover(&self) {
        let from = match (self.tracks, self.cursor.get()) {
            (true, Some(c)) => c + 1,
            _ => 1,
        };
        let to = self.source.get();
        let written = self.export(from, to, true, usize::MAX);
        self.manifest.set(self.manifest.get() + signed(written));
        if written > 0 {
            self.manifest_files.set(self.manifest_files.get() + 1);
        }
        if self.tracks {
            self.cursor.set(Some(to));
        }
        self.runs.borrow_mut().push("success".to_string());
        match self.fault {
            Fault::None => {}
            Fault::StrayEmptyPart => self.parts.borrow_mut().push(Part {
                ids: Vec::new(),
                declared: false,
            }),
            Fault::ExtraRowInOrphan => {
                if let Some(p) = self.parts.borrow_mut().iter_mut().find(|p| !p.declared) {
                    p.ids.push(1);
                }
            }
        }
    }
    fn parts_for(&self, rows: i64) -> usize {
        let pages =
            rows / self.page.unwrap_or(rows) + i64::from(rows % self.page.unwrap_or(rows) != 0);
        usize::try_from(pages).unwrap_or(usize::MAX)
    }
    fn first_part_rows(&self, rows: i64) -> i64 {
        self.page.map_or(rows, |p| p.min(rows))
    }
    fn manifest_rows(&self) -> i64 {
        self.manifest.get()
    }
    fn run_statuses(&self) -> Vec<String> {
        self.runs.borrow().clone()
    }
    fn cursor(&self) -> Option<String> {
        self.cursor.get().map(|c| c.to_string())
    }
    fn destination(&self) -> ModelDest {
        let parts = self.parts.borrow();
        let declared_ids: Vec<i64> = parts
            .iter()
            .filter(|p| p.declared)
            .flat_map(|p| p.ids.iter().copied())
            .collect();
        let distinct: BTreeSet<i64> = declared_ids.iter().copied().collect();
        ModelDest {
            parts: parts.len(),
            manifest_files: self.manifest_files.get(),
            declared: [
                signed(declared_ids.len()),
                signed(distinct.len()),
                distinct.first().copied().unwrap_or(0),
                distinct.last().copied().unwrap_or(0),
            ],
            physical: parts.iter().flat_map(|p| p.ids.iter().copied()).collect(),
        }
    }
}

const CONFIGS: [(bool, Option<i64>); 4] = [
    (true, None),
    (true, Some(3)),
    (false, None),
    (false, Some(3)),
];

fn passes<S: Scenario>(tracks: bool, page: Option<i64>, fault: Fault) -> bool {
    catch_unwind(AssertUnwindSafe(|| {
        S::check(&mut Model::new(tracks, page, fault));
    }))
    .is_ok()
}

fn every_config<S: Scenario>(fault: Fault) -> Vec<(bool, Option<i64>, bool)> {
    CONFIGS
        .iter()
        .map(|&(tracks, page)| (tracks, page, passes::<S>(tracks, page, fault)))
        .collect()
}

#[test]
fn every_body_passes_the_honest_model() {
    for (name, got) in [
        ("source_read", every_config::<AfterSourceRead>(Fault::None)),
        ("file_write", every_config::<AfterFileWrite>(Fault::None)),
        (
            "manifest_update",
            every_config::<AfterManifestUpdate>(Fault::None),
        ),
        (
            "cursor_commit",
            every_config::<AfterCursorCommit>(Fault::None),
        ),
    ] {
        assert!(
            got.iter().all(|c| c.2),
            "{name} fails the honest model: {got:?}"
        );
    }
}

#[test]
fn a_stray_empty_part_after_a_recovery_fails_every_body() {
    for (name, got) in [
        (
            "source_read",
            every_config::<AfterSourceRead>(Fault::StrayEmptyPart),
        ),
        (
            "file_write",
            every_config::<AfterFileWrite>(Fault::StrayEmptyPart),
        ),
        (
            "manifest_update",
            every_config::<AfterManifestUpdate>(Fault::StrayEmptyPart),
        ),
        (
            "cursor_commit",
            every_config::<AfterCursorCommit>(Fault::StrayEmptyPart),
        ),
    ] {
        assert!(
            got.iter().all(|c| !c.2),
            "{name} passes a stray part: {got:?}"
        );
    }
}

#[test]
fn an_extra_row_in_an_orphan_part_fails_the_bodies_that_leave_one() {
    for (name, got) in [
        (
            "file_write",
            every_config::<AfterFileWrite>(Fault::ExtraRowInOrphan),
        ),
        (
            "manifest_update",
            every_config::<AfterManifestUpdate>(Fault::ExtraRowInOrphan),
        ),
    ] {
        assert!(
            got.iter().all(|c| !c.2),
            "{name} passes an extra physical row: {got:?}"
        );
    }
}

#[test]
fn a_fixture_of_a_single_page_fails_every_body() {
    for (name, ok) in [
        (
            "source_read",
            passes::<AfterSourceRead>(true, Some(100), Fault::None),
        ),
        (
            "file_write",
            passes::<AfterFileWrite>(true, Some(100), Fault::None),
        ),
        (
            "manifest_update",
            passes::<AfterManifestUpdate>(true, Some(100), Fault::None),
        ),
        (
            "cursor_commit",
            passes::<AfterCursorCommit>(true, Some(100), Fault::None),
        ),
    ] {
        assert!(!ok, "{name} accepts a fixture one page long");
    }
}
