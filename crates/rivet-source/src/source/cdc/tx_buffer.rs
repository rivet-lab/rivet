//! A buffered source transaction and its overflow, in one place for every engine that buffers.

use std::collections::VecDeque;
use std::fmt::Display;
use std::path::PathBuf;

use crate::error::Result;
use crate::source::cdc;
use crate::source::cdc::spill::{Shapes, SpillFile, SpooledGroups, SpooledTx};
use crate::source::cdc::{ChangeEvent, Position, TxnFramer, max_tx_bytes, max_tx_rows};

/// How an engine's buffer is named to the operator; each engine states its own.
#[derive(Debug)]
pub struct TxTerms {
    /// Log prefix: `{tag} cdc:`.
    pub tag: &'static str,
    /// What one buffer holds, for the refusal.
    pub subject: &'static str,
    /// What one buffer is, for the spill lines.
    pub unit: &'static str,
    /// The spill file's label.
    pub label: &'static str,
    /// Why the spill line may repeat.
    pub repeats: &'static str,
    /// The `(rows, bytes)` of one buffer kept in memory while the rest can go to disk.
    pub head: (usize, usize),
}

/// The buffered-transaction memory backstop at `(row, byte)` caps.
pub fn check_tx_buffer_caps(
    terms: &TxTerms,
    rows: usize,
    bytes: usize,
    caps: (usize, usize),
) -> Result<()> {
    let TxTerms { tag, subject, .. } = terms;
    let (row_cap, byte_cap) = caps;
    if rows > row_cap {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_TRANSACTION_TOO_LARGE,
            "{tag} cdc: {subject} has more than {row_cap} rows — it must be \
             buffered whole (a transaction is never split across parts, which is what \
             makes a crash resume transaction-atomic), so this would exhaust memory. \
             Split the source transaction, or raise RIVET_CDC_MAX_TX_ROWS only if a \
             transaction this large is genuinely expected."
        );
    }
    if bytes > byte_cap {
        crate::rivet_bail!(
            crate::error::codes::SOURCE_CDC_TRANSACTION_TOO_LARGE,
            "{tag} cdc: {subject} needs more than {byte_cap} bytes of buffer \
             memory — it must be buffered whole (a transaction is never split \
             across parts), so this would exhaust memory. The estimate is resident \
             cost, so wide cells and sheer row count both land here. Split the \
             source transaction, or raise RIVET_CDC_MAX_TX_BYTES only if this much \
             buffering is genuinely acceptable."
        );
    }
    Ok(())
}

/// The memory one buffer may take, and where it goes past that.
pub(crate) struct Room {
    pub(crate) terms: &'static TxTerms,
    pub(crate) spill_dir: Option<PathBuf>,
    caps: (usize, usize),
    /// How loud the open spill's two lines are: a warning past a cap, else a debug line.
    level: log::Level,
    /// Why the spill directory could not be used; the buffer then stays in memory up to the caps.
    unspillable: Option<anyhow::Error>,
}

impl Room {
    /// The room of a buffer at explicit `(row, byte)` caps.
    pub(crate) fn new(
        terms: &'static TxTerms,
        spill_dir: Option<PathBuf>,
        caps: (usize, usize),
    ) -> Self {
        Self {
            terms,
            spill_dir,
            caps,
            level: log::Level::Debug,
            unspillable: None,
        }
    }

    /// The file a buffer of `rows` and `bytes` goes on in, `None` while it may stay in memory, or the refusal past the caps.
    pub(crate) fn overflow(
        &mut self,
        (rows, bytes): (usize, usize),
        at: &dyn Display,
    ) -> Result<Option<SpillFile>> {
        let over = check_tx_buffer_caps(self.terms, rows, bytes, self.caps);
        let past_head = rows > self.terms.head.0 || bytes > self.terms.head.1;
        if over.is_ok() && (!past_head || self.unspillable.is_some()) {
            return Ok(None);
        }
        let Some(dir) = self.spill_dir.as_deref() else {
            return over.map(|()| None);
        };
        if let Some(e) = self.unspillable.take() {
            return Err(e);
        }
        match SpillFile::create(dir, self.terms.label) {
            Ok(file) => {
                self.level = spill_level(over.is_err());
                log::log!(target: "rivet::source::cdc::tx_buffer", self.level,
                    "{}",
                    spill_line(self.terms, at, rows, bytes, dir)
                );
                Ok(Some(file))
            }
            Err(e) if over.is_ok() => {
                log::warn!(target: "rivet::source::cdc::tx_buffer",
                    "{} cdc: cannot spill to {}: {e:#}; a {} stays in memory up to the caps",
                    self.terms.tag, dir.display(), self.terms.unit
                );
                self.unspillable = Some(e);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Say how many rows came from memory and how many, in how many bytes, from disk.
    pub(crate) fn tell_split(&self, at: &dyn Display, head: usize, (tail, bytes): (usize, u64)) {
        log::log!(target: "rivet::source::cdc::tx_buffer", self.level,
            "{}",
            split_line(self.terms, at, head, tail, bytes)
        );
    }
}

/// One engine's in-flight transaction (or SQL Server poll batch).
pub struct TxBuffer {
    room: Room,
    head: Vec<ChangeEvent>,
    bytes: cdc::ResidentBytes,
    spill: Option<(SpillFile, Shapes)>,
}

/// A closed transaction's tail on disk, replayed after its head by [`replay`].
pub struct SpooledTail {
    rows: Spooled,
    shapes: Shapes,
}

/// The shape of a spooled tail.
enum Spooled {
    /// One transaction: the tail's last row closes it.
    One(SpooledTx),
    /// Several transactions (SQL Server): each row's successor decides whether it closes one.
    Groups(Box<SpooledGroups>),
}

impl TxBuffer {
    /// An empty buffer at the process caps; `spill_dir: None` makes crossing a cap a refusal.
    pub fn new(terms: &'static TxTerms, spill_dir: Option<PathBuf>) -> Self {
        Self::with_caps(terms, spill_dir, (max_tx_rows(), max_tx_bytes()))
    }

    /// An empty buffer at explicit `(row, byte)` caps.
    pub fn with_caps(
        terms: &'static TxTerms,
        spill_dir: Option<PathBuf>,
        caps: (usize, usize),
    ) -> Self {
        Self {
            room: Room::new(terms, spill_dir, caps),
            head: Vec::new(),
            bytes: cdc::ResidentBytes::default(),
            spill: None,
        }
    }

    /// Buffer `ev`, or append `record(&ev)` to the spill once the memory a buffer may hold was crossed.
    pub fn push(
        &mut self,
        ev: ChangeEvent,
        record: impl FnOnce(&ChangeEvent) -> Vec<u8>,
        at: &dyn Display,
    ) -> Result<()> {
        if let Some((sp, shapes)) = self.spill.as_mut() {
            return sp.push(&shapes.seal(ev, record));
        }
        self.bytes.add(&ev);
        self.head.push(ev);
        let held = (self.head.len(), self.bytes.bytes());
        if let Some(file) = self.room.overflow(held, at)? {
            self.spill = Some((file, Shapes::default()));
        }
        Ok(())
    }

    /// Drop everything buffered and spilled: a transaction that is re-read, deferred or discarded.
    pub fn clear(&mut self) {
        self.head.clear();
        self.bytes.reset();
        self.spill = None;
    }

    /// The in-memory head, in arrival order.
    pub fn head(&self) -> &[ChangeEvent] {
        &self.head
    }

    /// Rows on disk, `None` while nothing has spilled.
    pub fn spilled_rows(&self) -> Option<usize> {
        self.spill.as_ref().map(|(sp, _)| sp.len())
    }

    /// Close ONE transaction at `commit`: the head to deliver now, then the tail to [`replay`].
    pub fn close_transaction(
        &mut self,
        commit: &Position,
        at: &dyn Display,
    ) -> Result<(Vec<ChangeEvent>, Option<SpooledTail>)> {
        let mut head = std::mem::take(&mut self.head);
        self.bytes.reset();
        let Some((sp, _)) = self.spill.take() else {
            TxnFramer::close_group(&mut head, commit);
            return Ok((head, None));
        };
        TxnFramer::close_head_of_group(&mut head, commit, sp.len());
        self.room.tell_split(at, head.len(), (sp.len(), sp.bytes()));
        let tail = SpooledTx::new(sp.into_reader()?, commit.clone());
        let tail = SpooledTail {
            rows: Spooled::One(tail),
            shapes: Shapes::default(),
        };
        Ok((head, Some(tail)))
    }

    /// Close a buffer of SEVERAL transactions whose rows carry their own commit position.
    pub fn close_groups(
        &mut self,
        decode: fn(&[u8]) -> Result<ChangeEvent>,
        at: &dyn Display,
    ) -> Result<(Vec<ChangeEvent>, Option<SpooledTail>)> {
        let mut head = std::mem::take(&mut self.head);
        self.bytes.reset();
        let mut shapes = Shapes::default();
        let tail = match self.spill.take() {
            None => None,
            Some((sp, _)) => {
                self.room.tell_split(at, head.len(), (sp.len(), sp.bytes()));
                let open = |rec: &[u8]| shapes.open(rec, decode);
                Some(SpooledGroups::new(sp.into_reader()?, open)?)
            }
        };
        close_runs(
            &mut head,
            tail.as_ref().and_then(SpooledGroups::first_position),
        );
        Ok((
            head,
            tail.map(|g| SpooledTail {
                rows: Spooled::Groups(Box::new(g)),
                shapes,
            }),
        ))
    }
}

/// A spill past a cap is a warning; one that only keeps memory low is routine.
fn spill_level(past_cap: bool) -> log::Level {
    if past_cap {
        log::Level::Warn
    } else {
        log::Level::Debug
    }
}

/// The line that says a buffer crossed the cap and where its tail goes.
fn spill_line(
    terms: &TxTerms,
    at: &dyn Display,
    rows: usize,
    bytes: usize,
    dir: &std::path::Path,
) -> String {
    let TxTerms {
        tag, unit, repeats, ..
    } = terms;
    format!(
        "{tag} cdc: {unit} at {at} passed the in-memory cap at {rows} rows / {bytes} \
         bytes — spilling the rest to {} rather than failing the run. Every \
         transaction is still delivered whole and atomically, in one part.{repeats}",
        dir.display()
    )
}

/// The line live tests and the soak parse for the memory/disk split.
fn split_line(terms: &TxTerms, at: &dyn Display, head: usize, tail: usize, bytes: u64) -> String {
    let TxTerms { tag, unit, .. } = terms;
    format!(
        "{tag} cdc: {unit} at {at} delivered {head} rows from memory and {tail} from disk \
         ({bytes} bytes spilled)"
    )
}

/// Does the head's group continue onto the tail?
fn head_group_continues_on_disk(
    group: &Position,
    is_last_head_group: bool,
    tail_first: Option<&Position>,
) -> bool {
    is_last_head_group && tail_first == Some(group)
}

/// Close each run of rows sharing a position at its last row; the last run stays open when the tail starts in it.
fn close_runs(evs: &mut [ChangeEvent], tail_first: Option<&Position>) {
    let n = evs.len();
    let mut seen = 0;
    for group in evs.chunk_by_mut(|a, b| a.position == b.position) {
        seen += group.len();
        let Some(commit) = group.first().map(|ev| ev.position.clone()) else {
            continue;
        };
        let continues = head_group_continues_on_disk(&commit, seen == n, tail_first);
        TxnFramer::close_head_of_group(group, &commit, usize::from(continues));
    }
}

impl SpooledTail {
    /// The next tail row, decoded and closed, or `None` once the tail is done.
    fn next_event(
        &mut self,
        decode: impl Fn(&[u8]) -> Result<ChangeEvent>,
    ) -> Result<Option<ChangeEvent>> {
        let shapes = &mut self.shapes;
        let open = |rec: &[u8]| shapes.open(rec, &decode);
        match &mut self.rows {
            Spooled::One(t) => t.next_event(open),
            Spooled::Groups(g) => g.next_event(open),
        }
    }

    /// Rows not yet handed out.
    fn remaining(&self) -> usize {
        match &self.rows {
            Spooled::One(t) => t.remaining(),
            Spooled::Groups(g) => g.remaining(),
        }
    }
}

/// Committed changes not handed out yet: the rows in memory, then the tail on disk.
#[derive(Default)]
pub struct Committed {
    head: VecDeque<ChangeEvent>,
    tail: Option<SpooledTail>,
}

impl Committed {
    /// Whether everything was handed out.
    pub fn is_empty(&self) -> bool {
        self.head.is_empty() && self.tail.is_none()
    }

    /// Take a closed buffer: its `head` and the `tail` that follows it.
    pub fn hold(&mut self, head: Vec<ChangeEvent>, tail: Option<SpooledTail>) {
        self.head.extend(head);
        self.tail = tail;
    }

    /// The next change in memory, without handing it out.
    pub fn first(&self) -> Option<&ChangeEvent> {
        self.head.front()
    }

    /// The next change; `None` when everything was handed out.
    pub fn next(
        &mut self,
        decode: impl Fn(&[u8]) -> Result<ChangeEvent>,
    ) -> Option<Result<ChangeEvent>> {
        match self.head.pop_front() {
            Some(ev) => Some(Ok(ev)),
            None => replay(&mut self.tail, decode).transpose(),
        }
    }
}

/// The next row of `slot`'s tail; the tail (and its file) is dropped the moment it is finished.
pub fn replay(
    slot: &mut Option<SpooledTail>,
    decode: impl Fn(&[u8]) -> Result<ChangeEvent>,
) -> Result<Option<ChangeEvent>> {
    let Some(tail) = slot.as_mut() else {
        return Ok(None);
    };
    let out = tail.next_event(decode)?;
    if out.is_none() || tail.remaining() == 0 {
        *slot = None;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::spill::{decode_event, encode_event};
    use crate::source::cdc::tx_buffer::{
        Committed, SpooledTail, TxBuffer, TxTerms, check_tx_buffer_caps, close_runs,
        head_group_continues_on_disk, replay, spill_level, spill_line, split_line,
    };
    use crate::source::cdc::value::RivetValue;
    use crate::source::cdc::{ChangeEvent, ChangeOp, Position, value};
    use serde_json::json;

    const TERMS: TxTerms = TxTerms {
        tag: "eng",
        subject: "one unit of work",
        unit: "unit",
        label: "eng-unit",
        head: (usize::MAX, usize::MAX),
        repeats: " Once more.",
    };

    fn row(id: i64, lsn: &str) -> ChangeEvent {
        ChangeEvent {
            op: ChangeOp::Insert,
            schema: "public".into(),
            table: "t".into(),
            before: None,
            after: Some(vec![RivetValue::Int(id)]),
            position: Position::new(json!({ "lsn": lsn })),
            committed: true,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        }
    }

    fn id(ev: &ChangeEvent) -> i64 {
        match ev.after.as_deref() {
            Some([RivetValue::Int(i)]) => *i,
            other => panic!("unexpected image {other:?}"),
        }
    }

    /// Head then the replayed tail, as `(id, lsn, committed)`.
    fn deliver(
        (head, mut tail): (Vec<ChangeEvent>, Option<SpooledTail>),
    ) -> Vec<(i64, String, bool)> {
        let mut out: Vec<ChangeEvent> = head;
        while let Some(ev) = replay(&mut tail, decode_event).expect("replay") {
            out.push(ev);
        }
        assert!(tail.is_none(), "a finished tail must be dropped");
        out.iter()
            .map(|e| {
                (
                    id(e),
                    e.position.json()["lsn"].as_str().unwrap().to_string(),
                    e.committed,
                )
            })
            .collect()
    }

    fn fill(buf: &mut TxBuffer, rows: &[(i64, &str)]) {
        for &(i, lsn) in rows {
            buf.push(row(i, lsn), encode_event, &lsn).expect("push");
        }
    }

    /// Five rows at a cap of 2: the cap is crossed mid-transaction and the last row is on disk.
    #[test]
    fn a_spilled_transaction_closes_only_on_its_last_row_on_disk() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (2, usize::MAX));
        fill(
            &mut buf,
            &[(1, "x"), (2, "x"), (3, "x"), (4, "x"), (5, "x")],
        );
        assert_eq!(
            buf.head().len(),
            3,
            "the row that crosses the cap stays in memory"
        );
        assert_eq!(buf.spilled_rows(), Some(2));
        let commit = Position::new(json!({ "lsn": "0/C" }));
        let got = deliver(buf.close_transaction(&commit, &"0/C").expect("close"));
        assert_eq!(
            got,
            [1, 2, 3, 4, 5]
                .map(|i| (i, "0/C".to_string(), i == 5))
                .to_vec(),
            "every row carries the COMMIT position and only the last closes the \
             transaction — a `committed` on the head lets the sink roll, checkpoint \
             and ack mid-transaction, and a crash before the tail's flush loses it"
        );
        assert_eq!(buf.spilled_rows(), None, "a close leaves the buffer empty");
        assert!(buf.head().is_empty());
    }

    /// The changes held for the reader come out once each, memory before disk, and none is left behind.
    #[test]
    fn held_changes_come_out_once_each_until_nothing_is_left() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (1, usize::MAX));
        fill(&mut buf, &[(1, "x"), (2, "x"), (3, "x")]);
        let commit = Position::new(json!({ "lsn": "0/C" }));
        let (head, tail) = buf.close_transaction(&commit, &"0/C").expect("close");
        assert_eq!((head.len(), tail.is_some()), (2, true), "fixture: no tail");
        let mut held = Committed::default();
        assert!(held.is_empty() && held.first().is_none());
        held.hold(head, tail);
        for (expected, in_memory) in [(1, true), (2, true), (3, false)] {
            assert!(!held.is_empty(), "row {expected} is still held");
            assert_eq!(held.first().map(id), in_memory.then_some(expected));
            let next = held
                .next(decode_event)
                .expect("a held row")
                .expect("decode");
            assert_eq!(id(&next), expected);
        }
        assert!(held.next(decode_event).is_none());
        assert!(held.is_empty());
    }

    /// Under the cap nothing spills: one close, last row committed, no tail.
    #[test]
    fn an_unspilled_transaction_closes_on_its_last_row_with_no_tail() {
        let mut buf = TxBuffer::with_caps(&TERMS, None, (5, usize::MAX));
        fill(&mut buf, &[(1, "x"), (2, "x")]);
        let commit = Position::new(json!({ "lsn": "f:9" }));
        let (head, tail) = buf.close_transaction(&commit, &"f:9").expect("close");
        assert!(tail.is_none());
        assert_eq!(
            head.iter().map(|e| e.committed).collect::<Vec<_>>(),
            [false, true]
        );
    }

    /// With no spill directory the cap is a refusal that names it, on the row that crosses it.
    #[test]
    fn crossing_a_cap_without_a_spill_dir_refuses_naming_the_cap() {
        let mut buf = TxBuffer::with_caps(&TERMS, None, (2, usize::MAX));
        fill(&mut buf, &[(1, "a"), (2, "a")]);
        let err = buf
            .push(row(3, "a"), encode_event, &"a")
            .expect_err("past the cap")
            .to_string();
        assert!(
            err.contains("eng cdc: one unit of work has more than 2 rows")
                && err.contains("RIVET_CDC_MAX_TX_ROWS"),
            "{err}"
        );
        let mut buf = TxBuffer::with_caps(&TERMS, None, (usize::MAX, 1));
        let err = buf
            .push(row(1, "a"), encode_event, &"a")
            .expect_err("past the byte cap")
            .to_string();
        assert!(
            err.contains("eng cdc: one unit of work needs more than 1 bytes")
                && err.contains("RIVET_CDC_MAX_TX_BYTES"),
            "{err}"
        );
    }

    const LOW_HEAD: TxTerms = TxTerms {
        head: (2, usize::MAX),
        ..TERMS
    };

    /// Past the head an engine keeps, the rest goes to disk far under the caps, as a debug line; without a directory it stays in memory.
    #[test]
    fn the_rows_past_an_engines_head_go_to_disk_under_the_caps() {
        let d = tempfile::tempdir().expect("dir");
        let caps = (100, usize::MAX);
        let rows = [(1, "x"), (2, "x"), (3, "x"), (4, "x"), (5, "x")];
        let mut buf = TxBuffer::with_caps(&LOW_HEAD, Some(d.path().to_path_buf()), caps);
        fill(&mut buf, &rows);
        assert_eq!((buf.head().len(), buf.spilled_rows()), (3, Some(2)));
        assert_eq!(buf.room.level, log::Level::Debug);
        assert_eq!(spill_level(true), log::Level::Warn);

        const WIDE: TxTerms = TxTerms {
            head: (usize::MAX, 1),
            ..TERMS
        };
        let mut buf = TxBuffer::with_caps(&WIDE, Some(d.path().to_path_buf()), caps);
        fill(&mut buf, &rows);
        assert_eq!(buf.spilled_rows(), Some(4), "the byte half of the head");

        let mut buf = TxBuffer::with_caps(&LOW_HEAD, None, caps);
        fill(&mut buf, &rows);
        assert_eq!((buf.head().len(), buf.spilled_rows()), (5, None));
    }

    /// A directory that cannot be used costs memory, not the run, until a cap is crossed; then its own error is the refusal.
    #[test]
    fn an_unusable_spill_directory_fails_only_past_a_cap() {
        let d = tempfile::tempdir().expect("dir");
        let file = d.path().join("a-file");
        std::fs::write(&file, b"").unwrap();
        let mut buf = TxBuffer::with_caps(&LOW_HEAD, Some(file.join("under")), (4, usize::MAX));
        fill(&mut buf, &[(1, "x"), (2, "x"), (3, "x"), (4, "x")]);
        assert_eq!((buf.head().len(), buf.spilled_rows()), (4, None));
        let err = buf
            .push(row(5, "x"), encode_event, &"x")
            .expect_err("past the cap");
        assert!(err.downcast_ref::<std::io::Error>().is_some(), "{err:#}");
    }

    /// Rows read back from disk share one copy of the column lists they have in common.
    #[test]
    fn replayed_rows_share_their_column_lists() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&LOW_HEAD, Some(d.path().to_path_buf()), (100, 1 << 30));
        for (i, col) in ["a", "a", "a", "a", "a", "b"].iter().enumerate() {
            let list = || Some(std::sync::Arc::from(vec![col.to_string()]));
            let ev = ChangeEvent {
                image_names: list(),
                before_names: list(),
                image_types: list(),
                image_labels: Some(std::sync::Arc::from(vec![value::WireLabels {
                    column: col.to_string(),
                    labels: None,
                }])),
                ..row(i64::try_from(i).unwrap(), "x")
            };
            buf.push(ev, encode_event, &"x").unwrap();
        }
        let (_, mut tail) = buf
            .close_transaction(&Position::new(json!({ "lsn": "c" })), &"c")
            .expect("close");
        let mut next = || replay(&mut tail, decode_event).unwrap().unwrap();
        let (a, same, b) = (next(), next(), next());
        let one = |x: &ChangeEvent, y: &ChangeEvent| {
            let eq = |x: &Option<std::sync::Arc<[String]>>,
                      y: &Option<std::sync::Arc<[String]>>| {
                std::sync::Arc::ptr_eq(x.as_ref().unwrap(), y.as_ref().unwrap())
            };
            [
                eq(&x.image_names, &y.image_names),
                eq(&x.before_names, &y.before_names),
                eq(&x.image_types, &y.image_types),
                std::sync::Arc::ptr_eq(
                    x.image_labels.as_ref().unwrap(),
                    y.image_labels.as_ref().unwrap(),
                ),
            ]
        };
        assert_eq!(one(&a, &same), [true; 4]);
        assert_eq!(same.image_types.as_deref(), Some(&["a".to_string()][..]));
        assert_eq!(same.image_labels.as_ref().unwrap()[0].column, "a");
        assert_eq!(one(&same, &b), [false; 4]);
        assert_eq!(b.image_names.as_deref(), Some(&["b".to_string()][..]));
    }

    /// A cap is crossed only strictly past it, on rows and on bytes.
    #[test]
    fn a_buffer_exactly_at_a_cap_still_fits() {
        assert!(check_tx_buffer_caps(&TERMS, 2, 10, (2, 10)).is_ok());
        assert!(check_tx_buffer_caps(&TERMS, 3, 10, (2, 10)).is_err());
        let err = check_tx_buffer_caps(&TERMS, 2, 11, (2, 10)).expect_err("bytes");
        assert!(
            err.to_string()
                .contains("eng cdc: one unit of work needs more than 10 bytes"),
            "{err}"
        );
    }

    /// The two operator lines carry what live tests and the soak parse, in the words the engine states.
    #[test]
    fn the_spill_lines_carry_the_engines_words_the_cap_and_the_split() {
        let dir = std::path::Path::new("/spill");
        let spill = spill_line(&TERMS, &"0/A", 3, 99, dir);
        assert!(
            spill.starts_with("eng cdc: unit at 0/A passed the in-memory cap at 3 rows / 99 bytes")
                && spill.contains("spilling the rest to /spill")
                && spill.ends_with("in one part. Once more."),
            "{spill}"
        );
        assert_eq!(
            split_line(&TERMS, &"b.000001:4", 3, 2, 70),
            "eng cdc: unit at b.000001:4 delivered 3 rows from memory and 2 from \
             disk (70 bytes spilled)"
        );
    }

    /// The spill file is named by the engine's own label.
    #[test]
    fn a_spill_file_carries_the_engines_label() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (0, usize::MAX));
        fill(&mut buf, &[(1, "x")]);
        let name = std::fs::read_dir(d.path())
            .unwrap()
            .next()
            .expect("one spill file")
            .unwrap()
            .file_name()
            .into_string()
            .unwrap();
        assert!(name.starts_with("rivet-spill-eng-unit-"), "{name}");
    }

    /// `clear` drops head, byte count and spill, so the next transaction starts under the cap.
    #[test]
    fn a_cleared_buffer_forgets_the_head_the_bytes_and_the_spill() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (1, 1 << 20));
        fill(&mut buf, &[(1, "x"), (2, "x"), (3, "x")]);
        assert_eq!(buf.spilled_rows(), Some(1));
        buf.clear();
        assert_eq!(buf.spilled_rows(), None);
        assert!(buf.head().is_empty());
        assert_eq!(
            buf.bytes.bytes(),
            0,
            "a stale byte count would trip the next transaction's cap"
        );
    }

    /// A poll batch of 2-1-2 groups spilled after the 4th row: each group closes on its own last row.
    #[test]
    fn a_spilled_batch_closes_each_group_on_its_own_last_row() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (3, usize::MAX));
        fill(
            &mut buf,
            &[(1, "a"), (2, "a"), (3, "b"), (4, "c"), (5, "c"), (6, "d")],
        );
        assert_eq!(buf.spilled_rows(), Some(2), "rows 5 and 6 are on disk");
        let got = deliver(buf.close_groups(decode_event, &"d").expect("close"));
        assert_eq!(
            got,
            vec![
                (1, "a".into(), false),
                (2, "a".into(), true),
                (3, "b".into(), true),
                (4, "c".into(), false),
                (5, "c".into(), true),
                (6, "d".into(), true),
            ]
        );
    }

    /// An unspilled batch closes every run in memory.
    #[test]
    fn an_unspilled_batch_closes_every_run_in_memory() {
        let mut buf = TxBuffer::with_caps(&TERMS, None, (10, usize::MAX));
        fill(&mut buf, &[(1, "a"), (2, "a"), (3, "b")]);
        let (head, tail) = buf.close_groups(decode_event, &"b").expect("close");
        assert!(tail.is_none());
        assert_eq!(
            head.iter().map(|e| e.committed).collect::<Vec<_>>(),
            [false, true, true]
        );
    }

    /// Every arm of the head/tail group-boundary question.
    #[test]
    fn a_head_group_continues_on_disk_only_when_the_tail_starts_in_it() {
        let a = Position::new(json!({ "lsn": "0x01" }));
        let b = Position::new(json!({ "lsn": "0x02" }));
        assert!(head_group_continues_on_disk(&a, true, Some(&a)));
        assert!(
            !head_group_continues_on_disk(&a, true, Some(&b)),
            "the tail starts a new one"
        );
        assert!(
            !head_group_continues_on_disk(&a, true, None),
            "nothing spilled"
        );
        assert!(
            !head_group_continues_on_disk(&a, false, Some(&a)),
            "a group followed by another in memory has ended, whatever is on disk"
        );
    }

    /// Only the LAST run can continue onto disk.
    #[test]
    fn each_run_commits_only_on_its_last_row() {
        let close = |tail: Option<&str>| {
            let mut evs: Vec<ChangeEvent> = ["a", "a", "b", "c", "c"]
                .iter()
                .enumerate()
                .map(|(i, l)| row(i64::try_from(i).unwrap(), l))
                .collect();
            let tail = tail.map(|l| Position::new(json!({ "lsn": l })));
            close_runs(&mut evs, tail.as_ref());
            evs.iter().map(|e| e.committed).collect::<Vec<_>>()
        };
        assert_eq!(close(None), [false, true, true, false, true]);
        assert_eq!(
            close(Some("c")),
            [false, true, true, false, false],
            "c continues on disk"
        );
        assert_eq!(
            close(Some("a")),
            [false, true, true, false, true],
            "only the last run can continue"
        );
    }

    /// A tail is handed out row by row and dropped (its file deleted) after the last one.
    #[test]
    fn replay_drops_the_tail_after_its_last_row_and_not_before() {
        let d = tempfile::tempdir().expect("dir");
        let mut buf = TxBuffer::with_caps(&TERMS, Some(d.path().to_path_buf()), (1, usize::MAX));
        fill(&mut buf, &[(1, "x"), (2, "x"), (3, "x"), (4, "x")]);
        let (_, mut tail) = buf
            .close_transaction(&Position::new(json!({ "lsn": "c" })), &"c")
            .expect("close");
        let files = || std::fs::read_dir(d.path()).unwrap().count();
        assert_eq!(files(), 1);
        assert_eq!(id(&replay(&mut tail, decode_event).unwrap().unwrap()), 3);
        assert!(tail.is_some(), "one row is still on disk");
        assert_eq!(id(&replay(&mut tail, decode_event).unwrap().unwrap()), 4);
        assert!(tail.is_none(), "the finished tail is dropped at once");
        assert_eq!(files(), 0, "and its file with it");
        assert!(replay(&mut tail, decode_event).unwrap().is_none());
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::source::cdc::tx_buffer::{TxTerms, check_tx_buffer_caps};

    const TERMS: TxTerms = TxTerms {
        tag: "eng",
        subject: "one unit of work",
        unit: "unit",
        label: "eng-unit",
        head: (usize::MAX, usize::MAX),
        repeats: "",
    };

    /// Past the row cap or the byte cap: one code, usage, exit 1; under both: fine.
    #[test]
    fn a_transaction_past_the_buffer_caps_is_refused_by_code() {
        let err = check_tx_buffer_caps(&TERMS, 11, 0, (10, 1 << 30)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE", 1);
        let err = check_tx_buffer_caps(&TERMS, 1, 2048, (10, 1024)).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE", 1);
        assert!(check_tx_buffer_caps(&TERMS, 1, 1, (10, 1024)).is_ok());
    }
}
