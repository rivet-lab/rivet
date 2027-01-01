//! A unit of work whose rows arrive out of order: sorted runs on disk, merged once the last row is in.

use std::collections::VecDeque;
use std::fmt::Display;
use std::path::PathBuf;

use crate::error::Result;
use crate::source::cdc::spill::{Shapes, SpillFile, SpillReader, decode_event, encode_event};
use crate::source::cdc::tx_buffer::{Room, TxTerms};
use crate::source::cdc::{ChangeEvent, Position, ResidentBytes, max_tx_bytes, max_tx_rows};

/// The runs one unit of work may keep open; one more folds them into one.
const MAX_RUNS: usize = 64;

/// A row's place: its transaction, its number there, and the order of arrival between equals, or its name.
type Key = (u64, u64, u64);

/// The bit of a key's last part that says it is a name and not an order of arrival.
const NAMED: u64 = 1 << 63;

/// Rows being read, to be handed out in the order of their places.
pub struct SortedLog {
    room: Room,
    max_runs: usize,
    held: Vec<(Key, ChangeEvent)>,
    bytes: ResidentBytes,
    runs: Vec<Run>,
    arrived: u64,
}

impl SortedLog {
    /// An empty log at the process caps; `spill_dir: None` makes crossing a cap a refusal.
    pub fn new(terms: &'static TxTerms, spill_dir: Option<PathBuf>) -> Self {
        let room = Room::new(terms, spill_dir, (max_tx_rows(), max_tx_bytes()));
        Self::with_room(room, MAX_RUNS)
    }

    /// An empty log in `room` that keeps at most `max_runs` files.
    fn with_room(room: Room, max_runs: usize) -> Self {
        Self {
            room,
            max_runs,
            held: Vec::new(),
            bytes: ResidentBytes::default(),
            runs: Vec::new(),
            arrived: 0,
        }
    }

    /// Take the row number `number` of the transaction number `transaction`.
    pub fn push(
        &mut self,
        (transaction, number): (u64, u64),
        ev: ChangeEvent,
        at: &dyn Display,
    ) -> Result<()> {
        self.keep((transaction, number, self.arrived), ev, at)
    }

    /// Take a row that can arrive again: of those with one transaction, number and `name` one is handed out.
    pub fn push_named(
        &mut self,
        (transaction, number, name): (u64, u64, u64),
        ev: ChangeEvent,
        at: &dyn Display,
    ) -> Result<()> {
        self.keep((transaction, number, name + NAMED), ev, at)
    }

    /// Hold the row with `key`, in memory or in a run.
    fn keep(&mut self, key: Key, ev: ChangeEvent, at: &dyn Display) -> Result<()> {
        self.bytes.add(&ev);
        self.held.push((key, ev));
        self.arrived += 1;
        let (rows, bytes) = (self.held.len(), self.bytes.bytes());
        if self.runs.is_empty() {
            if let Some(file) = self.room.overflow((rows, bytes), at)? {
                self.runs.push(Run::new(file));
                self.write_held()?;
            }
        } else if rows > self.room.terms.head.0 || bytes > self.room.terms.head.1 {
            self.write_held()?;
        }
        Ok(())
    }

    /// Move the rows in memory to the end of a run they follow, or to a new one.
    fn write_held(&mut self) -> Result<()> {
        let mut held = std::mem::take(&mut self.held);
        self.bytes.reset();
        held.sort_by_key(|(key, _)| *key);
        let Some((first, _)) = held.first() else {
            return Ok(());
        };
        let follows = |run: &Run| run.last.cmp(&Some(*first)).is_lt();
        let at = match self.runs.iter().position(follows) {
            Some(at) => at,
            None => {
                self.fold_runs()?;
                self.runs.push(self.new_run()?);
                self.runs.len() - 1
            }
        };
        let Some(run) = self.runs.get_mut(at) else {
            return Ok(());
        };
        held.into_iter().try_for_each(|(key, ev)| run.push(key, ev))
    }

    /// Merge the runs into one when there may be no more of them.
    fn fold_runs(&mut self) -> Result<()> {
        if self.runs.len() < self.max_runs {
            return Ok(());
        }
        let mut whole = self.new_run()?;
        let mut merge = Merge::new(std::mem::take(&mut self.runs))?;
        while let Some((key, ev)) = merge.next_row()? {
            whole.push(key, ev)?;
        }
        self.runs.push(whole);
        Ok(())
    }

    /// An empty run in the spill directory.
    fn new_run(&self) -> Result<Run> {
        let dir = self.room.spill_dir.as_deref().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: a second file without a directory",
            )
        })?;
        SpillFile::create(dir, self.room.terms.label).map(Run::new)
    }

    /// Every row in order, all committed at `commit` by the last one.
    pub fn close(mut self, commit: Position, at: &dyn Display) -> Result<SortedRows> {
        let left = self.arrived;
        if self.runs.is_empty() {
            self.held.sort_by_key(|(key, _)| *key);
        } else {
            self.write_held()?;
            let rows = self.runs.iter().map(|run| run.file.len()).sum();
            let bytes = self.runs.iter().map(|run| run.file.bytes()).sum();
            self.room.tell_split(at, 0, (rows, bytes));
        }
        let mut rows = SortedRows {
            held: self.held.into(),
            merge: Merge::new(self.runs)?,
            left,
            next: None,
            commit,
        };
        rows.next = rows.read()?;
        Ok(rows)
    }
}

/// Rows in ascending order in one file.
struct Run {
    file: SpillFile,
    shapes: Shapes,
    last: Option<Key>,
}

impl Run {
    /// An empty run in `file`.
    fn new(file: SpillFile) -> Self {
        Self {
            file,
            shapes: Shapes::default(),
            last: None,
        }
    }

    /// Append one row.
    fn push(&mut self, key: Key, ev: ChangeEvent) -> Result<()> {
        let mut record = self.shapes.seal(ev, encode_event);
        for part in [key.0, key.1, key.2] {
            record.extend_from_slice(&part.to_be_bytes());
        }
        self.last = Some(key);
        self.file.push(&record)
    }
}

/// A run being read back, with its next row.
struct RunReader {
    rows: SpillReader,
    shapes: Shapes,
    next: Option<(Key, ChangeEvent)>,
}

impl RunReader {
    /// Take the next row and read the one after it.
    fn take(&mut self) -> Result<Option<(Key, ChangeEvent)>> {
        let after = self.rows.next_record().transpose()?;
        let after = after.map(|rec| self.open(&rec)).transpose()?;
        Ok(std::mem::replace(&mut self.next, after))
    }

    /// The row [`Run::push`] wrote as `rec`.
    fn open(&mut self, rec: &[u8]) -> Result<(Key, ChangeEvent)> {
        let short = || {
            crate::error::coded(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: a record without its place",
            )
        };
        let (rec, number) = rec.split_last_chunk::<8>().ok_or_else(short)?;
        let (rec, sequence) = rec.split_last_chunk::<8>().ok_or_else(short)?;
        let (rec, transaction) = rec.split_last_chunk::<8>().ok_or_else(short)?;
        let key = [transaction, sequence, number].map(|part| u64::from_be_bytes(*part));
        Ok((key.into(), self.shapes.open(rec, decode_event)?))
    }
}

/// The rows of several runs as one ascending sequence.
struct Merge(Vec<RunReader>);

impl Merge {
    /// Start reading `runs`.
    fn new(runs: Vec<Run>) -> Result<Self> {
        let open = |run: Run| -> Result<RunReader> {
            let mut reader = RunReader {
                rows: run.file.into_reader()?,
                shapes: Shapes::default(),
                next: None,
            };
            reader.take()?;
            Ok(reader)
        };
        runs.into_iter().map(open).collect::<Result<_>>().map(Self)
    }

    /// The lowest row left; a run read to its end is dropped with its file.
    fn next_row(&mut self) -> Result<Option<(Key, ChangeEvent)>> {
        self.0.retain(|run| run.next.is_some());
        let place = |run: &&mut RunReader| run.next.as_ref().map(|(key, _)| *key);
        match self.0.iter_mut().min_by_key(place) {
            Some(run) => run.take(),
            None => Ok(None),
        }
    }
}

/// The rows of a closed [`SortedLog`] not handed out yet; its files go with it.
pub struct SortedRows {
    held: VecDeque<(Key, ChangeEvent)>,
    merge: Merge,
    /// The rows not read yet.
    left: u64,
    /// The row handed out next.
    next: Option<(Key, ChangeEvent)>,
    commit: Position,
}

impl SortedRows {
    /// Whether every row was handed out.
    pub fn is_empty(&self) -> bool {
        self.next.is_none()
    }

    /// The next row, `None` after the last one.
    pub fn next_change(&mut self) -> Result<Option<ChangeEvent>> {
        let Some((key, mut ev)) = self.next.take() else {
            return Ok(None);
        };
        self.next = self.read()?;
        while self.next.as_ref().is_some_and(|(next, _)| *next == key) {
            self.next = self.read()?;
        }
        ev.position = self.commit.clone();
        ev.committed = self.next.is_none();
        Ok(Some(ev))
    }

    /// Read the lowest row left.
    fn read(&mut self) -> Result<Option<(Key, ChangeEvent)>> {
        let row = match self.held.pop_front() {
            Some(row) => Some(row),
            None => self.merge.next_row()?,
        };
        if row.is_none() {
            return Ok(None);
        }
        self.left = self.left.checked_sub(1).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::INTERNAL_SPILL,
                "cdc spill: more rows came back than went in",
            )
        })?;
        Ok(row)
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::sorted_log::{SortedLog, SortedRows};
    use crate::source::cdc::tx_buffer::{Room, TxTerms};
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position, ResidentBytes};
    use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    /// Three rows in memory, then a file.
    const TERMS: TxTerms = TxTerms {
        tag: "eng",
        subject: "one unit of work",
        unit: "unit",
        label: "eng-sorted",
        head: (3, usize::MAX),
        repeats: "",
    };

    const NO_CAPS: (usize, usize) = (usize::MAX, usize::MAX);

    /// An insert of `id` whose position is not known yet.
    fn row(id: i64) -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Insert,
            schema: "public".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![RivetValue::Int(id)]),
            position: Position::new(serde_json::Value::Null),
            committed: false,
            image_names: Some(Arc::from(["id".to_string()])),
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    /// A log over `dir` with at most `max_runs` files.
    fn log(dir: Option<&Path>, max_runs: usize) -> SortedLog {
        SortedLog::with_room(Room::new(&TERMS, dir.map(PathBuf::from), NO_CAPS), max_runs)
    }

    /// The commit every row carries.
    fn commit() -> Position {
        Position::new(serde_json::json!({ "scn": 7 }))
    }

    /// The ids handed out, after checking that all name the commit, their column, and only the last closes it.
    fn deliver(mut rows: SortedRows) -> Vec<i64> {
        let mut ids = Vec::new();
        while !rows.is_empty() {
            let ev = rows.next_change().unwrap().expect("a row is left");
            assert_eq!(ev.position, commit());
            assert_eq!(ev.image_names.as_deref(), Some(&["id".to_string()][..]));
            assert_eq!(ev.committed, rows.is_empty(), "row {}", ids.len());
            match ev.after.as_deref() {
                Some([RivetValue::Int(id)]) => ids.push(*id),
                other => panic!("unexpected image {other:?}"),
            }
        }
        assert!(rows.next_change().unwrap().is_none());
        ids
    }

    /// The number of files in `dir`.
    fn files(dir: &Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    /// Whatever the order of arrival and the number of files, rows come out by transaction and number.
    #[test]
    fn rows_come_out_by_transaction_and_number_in_any_order_of_arrival() {
        let ascending: Vec<u64> = (0..40).collect();
        let descending: Vec<u64> = (0..40).rev().collect();
        let shuffled: Vec<u64> = (0..40).map(|i| i * 17 % 40).collect();
        for (numbers, max_runs) in [
            (&ascending, 64),
            (&descending, 64),
            (&descending, 3),
            (&shuffled, 64),
            (&shuffled, 3),
            (&shuffled, 2),
        ] {
            let dir = tempfile::tempdir().unwrap();
            for spill in [Some(dir.path()), None] {
                let mut log = log(spill, max_runs);
                for n in numbers {
                    let id = i64::try_from(*n).unwrap();
                    log.push((n / 25, 100 - n % 25), row(id), &"7").unwrap();
                }
                let rows = log.close(commit(), &"7").unwrap();
                if spill.is_some() {
                    assert!(files(dir.path()) <= max_runs, "{max_runs}");
                    assert!(files(dir.path()) > 0);
                }
                let expected: Vec<i64> = (0..25).rev().chain((25..40).rev()).collect();
                assert_eq!(deliver(rows), expected);
                assert_eq!(files(dir.path()), 0, "the files go with the last row");
            }
        }
    }

    /// Rows that arrive in order take one file, and equal places keep the order of arrival.
    #[test]
    fn rows_in_order_take_one_file_and_equal_places_stay_as_they_came() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = log(Some(dir.path()), 64);
        for id in 0..20 {
            log.push((0, 5), row(id), &"7").unwrap();
            let held = usize::try_from((id + 1) % 4).unwrap();
            assert_eq!(log.held.len(), held, "row {id}");
            assert_eq!(files(dir.path()), usize::from(id >= 3), "row {id}");
        }
        assert_eq!(
            deliver(log.close(commit(), &"7").unwrap()),
            Vec::from_iter(0..20)
        );
    }

    /// A named row that arrives again is handed out once, from memory and from files, also as the last one.
    #[test]
    fn a_named_row_that_arrives_again_is_handed_out_once() {
        let dir = tempfile::tempdir().unwrap();
        for spill in [Some(dir.path()), None] {
            let mut log = log(spill, 2);
            for (number, name) in [
                (1, 9),
                (2, 7),
                (1, 9),
                (1, 8),
                (2, 7),
                (2, 7),
                (1, 8),
                (2, 7),
            ] {
                let id = i64::try_from(number * 10 + name).unwrap();
                log.push_named((0, number, name), row(id), &"7").unwrap();
            }
            let rows = log.close(commit(), &"7").unwrap();
            assert_eq!(deliver(rows), [18, 19, 27]);
        }
    }

    /// Rows go to the file once they take more than the head's bytes, before the file is there and after.
    #[test]
    fn a_portion_ends_past_the_bytes_of_the_head() {
        let mut two = ResidentBytes::default();
        (0..2).for_each(|id| two.add(&row(id)));
        let terms = Box::leak(Box::new(TxTerms {
            head: (usize::MAX, two.bytes()),
            ..TERMS
        }));
        let dir = tempfile::tempdir().unwrap();
        let room = Room::new(terms, Some(dir.path().to_path_buf()), NO_CAPS);
        let mut log = SortedLog::with_room(room, 64);
        let mut held = Vec::new();
        for id in 0..7 {
            log.push((0, 5), row(id), &"7").unwrap();
            held.push(log.held.len());
        }
        assert_eq!(held, [1, 2, 0, 1, 2, 0, 1]);
    }

    /// Files are folded into one when one more would pass the limit, and not before.
    #[test]
    fn files_are_folded_only_at_the_limit() {
        for (max_runs, expected) in [(64, [1, 2, 3, 4, 5, 6]), (3, [1, 2, 3, 2, 3, 2])] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = log(Some(dir.path()), max_runs);
            let mut runs = Vec::new();
            for id in 0..24 {
                log.push((0, 100 - id), row(0), &"7").unwrap();
                if id % 4 == 3 {
                    runs.push(files(dir.path()));
                }
            }
            assert_eq!(runs, expected, "at most {max_runs}");
        }
    }

    /// A unit past a cap says how many of its rows came from disk.
    #[test]
    fn a_unit_past_a_cap_says_what_came_from_disk() {
        install_warn_capture();
        let dir = tempfile::tempdir().unwrap();
        let caps = (3, usize::MAX);
        let room = Room::new(&TERMS, Some(dir.path().to_path_buf()), caps);
        let mut log = SortedLog::with_room(room, 64);
        for id in 0..9 {
            log.push((0, 5), row(id), &"sorted-split").unwrap();
        }
        assert_eq!(
            deliver(log.close(commit(), &"sorted-split").unwrap()).len(),
            9
        );
        let said = captured_warnings_mentioning("unit at sorted-split delivered");
        let split = "delivered 0 rows from memory and 9 from disk";
        assert!(
            matches!(&said[..], [line] if line.contains(split)),
            "{said:?}"
        );
    }

    /// A unit that fits in memory makes no file.
    #[test]
    fn a_small_unit_makes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = log(Some(dir.path()), 64);
        for (number, id) in [(3, 30), (1, 10), (2, 20)] {
            log.push((0, number), row(id), &"7").unwrap();
        }
        let rows = log.close(commit(), &"7").unwrap();
        assert_eq!(files(dir.path()), 0);
        assert_eq!(deliver(rows), [10, 20, 30]);
    }

    /// Without a directory the caps refuse; with one that cannot be made they still do, and rows stay in memory below them.
    #[test]
    fn a_unit_past_the_caps_is_refused_when_there_is_no_place_for_a_file() {
        let taken = tempfile::NamedTempFile::new().unwrap();
        for dir in [None, Some(taken.path().join("under-a-file"))] {
            let mut log = SortedLog::with_room(Room::new(&TERMS, dir, (5, usize::MAX)), 64);
            for id in 0..5 {
                log.push((0, 1), row(id), &"7").unwrap();
            }
            assert_eq!(log.held.len(), 5);
            assert!(log.push((0, 1), row(5), &"7").is_err());
        }
        let dir = Some(taken.path().join("under-a-file"));
        let mut log = SortedLog::with_room(Room::new(&TERMS, dir, (3, usize::MAX)), 64);
        for id in 0..3 {
            log.push((0, 1), row(id), &"7").unwrap();
        }
        assert!(log.push((0, 1), row(3), &"7").is_err());
    }
}
