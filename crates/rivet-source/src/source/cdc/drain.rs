//! The drain of a change stream: the one reader both CDC outputs share.

use std::time::Instant;

use crate::config::{CDC_SILENT_STOP, SourceType};
use crate::error::Result;
use crate::source::cdc::{
    ChangeEvent, ChangeStream, Next, Position, PositionStore, ReadTo, RowImage, StreamEnd, TxnSeq,
    open_partial_image_refusal,
};

/// What a drain's read found.
#[derive(Debug)]
pub enum Read {
    /// The next change, its place in its transaction stamped.
    Change(Box<ChangeEvent>),
    /// The stream paused after changes: an acknowledgement may let it hand out more.
    PassOver,
    /// The stream has nothing more.
    End,
}

/// Where a drain without an error stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainEnd {
    /// The stream had nothing more to hand out, and every commit it handed out is acknowledged.
    Drained,
    /// Changes may be left: the stream was not read to its end, the event cap stopped the drain, a commit is not acknowledged yet, or a change was read whose transaction was not taken to its end.
    Short,
}

/// How long a stream that stays up has been silent: counted from the end of the log at open, and again from each change of its tables.
#[derive(Default)]
struct Silence {
    /// When the count last started; none until the log is read to its end at open.
    since: Option<Instant>,
}

impl Silence {
    /// The stream read the log up to where it ended at open.
    fn caught_up(&mut self) {
        self.since.get_or_insert_with(Instant::now);
    }

    /// The stream handed out `ev`: a change of `tables`, or of any table when none is named, starts the count again.
    fn heard(&mut self, engine: SourceType, tables: &[String], ev: &ChangeEvent) {
        let named =
            |t: &String| crate::source::cdc::sink::table_matches(engine, t, &ev.schema, &ev.table);
        if self.since.is_some() && (tables.is_empty() || tables.iter().any(named)) {
            self.since = Some(Instant::now());
        }
    }

    /// Whether the stream was silent long enough to end.
    fn is_over(&self) -> bool {
        seeded!(
            "continuous-cdc-never-ends-over-a-silent-table",
            false,
            self.since.is_some_and(|t| t.elapsed() >= CDC_SILENT_STOP)
        )
    }
}

/// The event cap of a drain and what was counted against it.
struct EventCap {
    max: Option<usize>,
    delivered: usize,
    /// Whether the cap stopped the drain.
    hit: bool,
}

impl EventCap {
    /// Whether the count is at the cap, which then stops the drain.
    fn is_reached(&mut self) -> bool {
        self.hit |= self.max.is_some_and(|m| self.delivered >= m);
        self.hit
    }
}

/// Whether the run may still move the position of its stream, asked before each move.
type Permit<'s> = &'s dyn Fn() -> Result<()>;

/// Where a drain keeps its position, when it keeps one, and whether it may still move it.
struct Keeper<'s> {
    store: Option<&'s dyn PositionStore>,
    permit: Option<Permit<'s>>,
}

impl Keeper<'_> {
    /// The refusal of the run's permit, when it has one.
    fn permitted(&self) -> Result<()> {
        self.permit.map_or(Ok(()), |ask| ask())
    }

    /// Keep `to` while that is permitted.
    fn save(&self, to: &ReadTo) -> Result<()> {
        self.permitted()?;
        self.store.map_or(Ok(()), |at| at.save(to))
    }
}

/// How far the changes a drain handed out were taken.
#[derive(Default)]
struct Taken {
    last_commit: Option<Position>,
    /// Whether the source was not told about the last commit yet.
    unacked: bool,
    /// Whether a change was read past the last commit.
    open: bool,
}

/// A change stream under drain: the only caller of its read, and the keeper of what was delivered and acknowledged.
pub struct Drain<'s> {
    stream: &'s mut dyn ChangeStream,
    /// The configured tables; none configured means every table.
    tables: &'s [String],
    keeper: Keeper<'s>,
    seq: TxnSeq,
    silence: Silence,
    /// Whether the pass under way handed out a change.
    yielded: bool,
    /// How the stream said it ended on the last read, none after a change.
    end: Option<StreamEnd>,
    taken: Taken,
    cap: EventCap,
}

impl<'s> Drain<'s> {
    /// A drain of the changes of `tables` in `stream` that keeps its position in `checkpoint` and stops at the first commit past `max_events`.
    pub fn new(
        stream: &'s mut dyn ChangeStream,
        tables: &'s [String],
        checkpoint: Option<&'s dyn PositionStore>,
        max_events: Option<usize>,
    ) -> Self {
        Self {
            stream,
            tables,
            keeper: Keeper {
                store: checkpoint,
                permit: None,
            },
            seq: TxnSeq::default(),
            silence: Silence::default(),
            yielded: false,
            end: None,
            taken: Taken::default(),
            cap: EventCap {
                max: max_events,
                delivered: 0,
                hit: false,
            },
        }
    }

    /// This drain, stopped by the error of `permit` before the position moves.
    pub fn while_permitted(mut self, permit: Permit<'s>) -> Self {
        self.keeper.permit = Some(permit);
        self
    }

    /// The next change, or why there is none; a stream that waits for more is read on until it is silent for too long.
    pub fn read(&mut self) -> Result<Read> {
        match self.next_while_heard()? {
            Some(mut ev) => {
                self.yielded |= seeded!("cdc-drain-pass-count-pinned-at-zero", false, true);
                self.seq.stamp(&mut ev);
                self.taken.open = seeded!("cdc-frontier-passes-an-undelivered-change", false, true);
                Ok(Read::Change(ev))
            }
            None if std::mem::take(&mut self.yielded) => Ok(Read::PassOver),
            None => Ok(Read::End),
        }
    }

    /// The next change of the stream, `None` when it paused or ended, or was silent for too long and is ended here.
    fn next_while_heard(&mut self) -> Result<Option<Box<ChangeEvent>>> {
        let engine = self.stream.engine();
        self.end = None;
        loop {
            if !self.yielded {
                self.keeper.permitted()?;
            }
            let wait = match self.stream.next()? {
                Next::Change(ev) => {
                    self.silence.heard(engine, self.tables, &ev);
                    return Ok(Some(ev));
                }
                Next::Paused(wait) => wait,
                Next::Ended(end) => {
                    self.end = Some(end);
                    return Ok(None);
                }
            };
            if wait.caught_up() {
                self.silence.caught_up();
            }
            if self.silence.is_over() {
                self.end = Some(wait.stop()?);
                return Ok(None);
            }
        }
    }

    /// The ordinal of one more change at `position`, for a change delivered as two.
    pub fn next_seq(&mut self, position: &Position) -> u64 {
        self.seq.next(position)
    }

    /// Note that everything up to the commit at `position` was taken.
    pub fn commit(&mut self, position: Position) {
        self.taken.last_commit = Some(position);
        self.taken.unacked = true;
        self.taken.open = false;
    }

    /// Count `changes` against the event cap.
    pub fn count(&mut self, changes: usize) {
        self.cap.delivered += changes;
    }

    /// Whether the event cap stops the drain at the commit just noted.
    pub fn stops_at_cap(&mut self) -> Result<bool> {
        if !self.cap.is_reached() {
            return Ok(false);
        }
        if seeded!("capped-run-skips-remainder", true, false) {
            while let Next::Change(rest) = self.stream.next()? {
                if rest.committed {
                    self.save(&rest.position)?;
                    self.commit(rest.position);
                }
            }
        }
        Ok(true)
    }

    /// Whether a commit was taken that the source was not told about.
    pub fn owes_an_ack(&self) -> bool {
        self.taken.unacked
    }

    /// Write the commit at `position` where the drain keeps its position, when it keeps one.
    pub fn save(&self, position: &Position) -> Result<()> {
        self.keep(ReadTo::delivered(position.clone()))
    }

    /// Write `to` where the drain keeps its position, with what the engine adds to verify a later resume.
    fn keep(&self, to: ReadTo) -> Result<()> {
        self.keeper.save(&to.map(|p| self.stream.checkpoint_of(p)))
    }

    /// Keep the last commit taken.
    pub fn save_last(&self) -> Result<()> {
        self.taken
            .last_commit
            .as_ref()
            .map_or(Ok(()), |p| self.save(p))
    }

    /// Tell the source that everything up to the last commit taken is delivered.
    pub fn ack(&mut self) -> Result<()> {
        self.keeper.permitted()?;
        if let Some(p) = &self.taken.last_commit {
            self.stream.ack(p)?;
        }
        self.taken.unacked = false;
        Ok(())
    }

    /// Close the drain, for every output: refuse an image that went partial while it ran, then keep the position past everything a stream read when it says where it ended.
    pub fn close(mut self) -> Result<DrainEnd> {
        if let (true, RowImage::Partial { why }) = (
            seeded!("cdc-hot-added-column-dropped", false, true),
            self.stream.row_image(self.tables)?,
        ) {
            return Err(open_partial_image_refusal(self.stream.engine(), &why));
        }
        let end = self.end.take();
        let short = self.cap.hit || self.taken.unacked || self.taken.open;
        let Some(end) = end.filter(|_| !short) else {
            return Ok(DrainEnd::Short);
        };
        match end {
            StreamEnd::ReadTo(to) => self.keep(to)?,
            StreamEnd::AtLastCommit(why) => {
                log::debug!("cdc: the position stays at the last commit delivered: {why}");
            }
        }
        Ok(DrainEnd::Drained)
    }
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::error::Result;
    use crate::source::cdc::CheckpointFile;
    use crate::source::cdc::drain::{Drain, DrainEnd, Read, Silence};
    use crate::source::cdc::{
        ChangeEvent, ChangeOp, ChangeStream, Next, Position, ReadTo, ReadableColumns, RowImage,
        StreamEnd, Waiting,
    };
    use std::collections::VecDeque;
    use std::time::Instant;

    /// A stream that hands out its script, `None` being a pause, and remembers what it was told.
    struct Scripted {
        script: VecDeque<Option<ChangeEvent>>,
        acked: Vec<serde_json::Value>,
        image: RowImage,
        /// How it says it ended.
        end: StreamEnd,
        /// Whether the stream stays up, and whether it has read the log to its end at open.
        up: Option<bool>,
    }

    impl Waiting for Scripted {
        fn caught_up(&self) -> bool {
            self.up == Some(true)
        }
        fn stop(&mut self) -> Result<StreamEnd> {
            self.up = None;
            Ok(self.end.clone())
        }
    }

    impl ChangeStream for Scripted {
        fn next(&mut self) -> Result<Next<'_>> {
            Ok(match (self.script.pop_front().flatten(), self.up) {
                (Some(ev), _) => Next::Change(Box::new(ev)),
                (None, Some(_)) => Next::Paused(self),
                (None, None) => Next::Ended(self.end.clone()),
            })
        }
        fn row_image(&mut self, _tables: &[String]) -> Result<RowImage> {
            Ok(self.image.clone())
        }
        fn retention_warnings(&mut self) -> Vec<String> {
            Vec::new()
        }
        fn ack(&mut self, position: &Position) -> Result<()> {
            self.acked.push(position.json().clone());
            Ok(())
        }
        fn opened_keys(&self) -> &crate::source::cdc::OpenedKeys {
            &crate::source::cdc::OpenedKeys::NOT_READ
        }

        fn resolved_identity(&self, _configured: &str) -> Option<(String, String)> {
            None
        }
        fn readable_columns(&self, _configured: &str) -> Option<ReadableColumns> {
            None
        }
        fn checkpoint_of(&self, position: &Position) -> Position {
            position.clone()
        }
        fn engine(&self) -> SourceType {
            SourceType::Postgres
        }

        fn into_source(self: Box<Self>) -> Option<Box<dyn crate::source::Source>> {
            None
        }
    }

    /// The position `n`.
    fn at(n: i64) -> Position {
        Position::new(serde_json::json!({ "lsn": n }))
    }

    /// A stream of changes given as `(position, committed)`, `None` being a pause.
    fn stream(script: &[Option<(i64, bool)>]) -> Scripted {
        let change = |(n, committed)| ChangeEvent {
            op: ChangeOp::Insert,
            schema: "s".into(),
            table: "t".into(),
            before: None,
            after: None,
            position: at(n),
            committed,
            image_names: None,
            seq: 0,
            poison: None,
            row_id: None,
            before_names: None,
            before_poison: None,
            image_labels: None,
            image_types: None,
        };
        Scripted {
            script: script.iter().map(|c| c.map(change)).collect(),
            acked: Vec::new(),
            image: RowImage::Whole,
            end: StreamEnd::ReadTo(ReadTo::end_of_log(at(99))),
            up: None,
        }
    }

    /// The position a checkpoint file holds, `None` without a file.
    fn saved(at: &CheckpointFile) -> Option<i64> {
        let text = std::fs::read_to_string(&at.0).ok()?;
        serde_json::from_str::<serde_json::Value>(&text).unwrap()["lsn"].as_i64()
    }

    /// A pause after changes is followed by another pass, a pause after nothing ends the drain, and changes are numbered within their transaction.
    #[test]
    fn a_pass_that_yielded_is_followed_by_another_and_an_empty_one_ends_the_drain() {
        let mut s = stream(&[
            Some((1, false)),
            Some((1, true)),
            None,
            Some((2, true)),
            None,
            None,
        ]);
        let mut drain = Drain::new(&mut s, &[], None, None);
        let mut seen = Vec::new();
        loop {
            seen.push(match drain.read().unwrap() {
                Read::Change(ev) => ev.seq.to_string(),
                Read::PassOver => "pause".into(),
                Read::End => break,
            });
        }
        assert_eq!(seen, ["0", "1", "pause", "0", "pause"]);
        assert_eq!([(); 2].map(|()| drain.next_seq(&at(2))), [1, 2]);
    }

    /// The source is told of the last commit taken, once, and the drain then owes nothing.
    #[test]
    fn the_last_commit_taken_is_saved_and_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let ck = CheckpointFile(dir.path().join("ck"));
        let mut s = stream(&[]);
        let mut drain = Drain::new(&mut s, &[], Some(&ck), None);
        assert!(!drain.owes_an_ack());
        drain.save_last().unwrap();
        drain.ack().unwrap();
        assert_eq!(saved(&ck), None, "no commit was taken");
        drain.commit(at(1));
        drain.commit(at(2));
        assert!(drain.owes_an_ack());
        drain.save_last().unwrap();
        assert_eq!(saved(&ck), Some(2));
        drain.ack().unwrap();
        assert!(!drain.owes_an_ack());
        assert_eq!(s.acked, [at(2).json().clone()]);
    }

    /// The cap stops at the count it names and leaves the rest unread.
    #[test]
    fn the_cap_stops_once_that_many_changes_are_counted() {
        let mut s = stream(&[Some((3, true))]);
        let mut drain = Drain::new(&mut s, &[], None, Some(3));
        drain.count(2);
        assert!(!drain.stops_at_cap().unwrap());
        drain.count(1);
        assert!(drain.stops_at_cap().unwrap());
        assert_eq!(drain.close().unwrap(), DrainEnd::Short);
        assert_eq!(s.script.len(), 1);
        let mut uncapped = Drain::new(&mut s, &[], None, None);
        uncapped.count(usize::MAX);
        assert!(!uncapped.stops_at_cap().unwrap());
    }

    /// Only a drain that owes nothing moves the checkpoint past everything read.
    #[test]
    fn a_closed_drain_checkpoints_the_frontier_only_when_it_is_whole() {
        let dir = tempfile::tempdir().unwrap();
        let ck = CheckpointFile(dir.path().join("ck"));
        let mut s = stream(&[]);
        let mut owing = Drain::new(&mut s, &[], Some(&ck), None);
        owing.commit(at(1));
        assert_eq!(owing.close().unwrap(), DrainEnd::Short);
        assert_eq!(saved(&ck), None);
        let mut cut = stream(&[Some((1, true)), Some((2, false))]);
        let mut cut = Drain::new(&mut cut, &[], Some(&ck), None);
        for _ in 0..2 {
            assert!(matches!(cut.read().unwrap(), Read::Change(_)));
        }
        assert_eq!(cut.close().unwrap(), DrainEnd::Short);
        assert_eq!(saved(&ck), None, "a change was read and not taken");
        let unread = Drain::new(&mut s, &[], Some(&ck), None);
        assert_eq!(unread.close().unwrap(), DrainEnd::Short);
        assert_eq!(saved(&ck), None, "nobody read the stream to its end");
        for (end, kept) in [
            (StreamEnd::AtLastCommit("a change was left"), None),
            (StreamEnd::ReadTo(ReadTo::end_of_log(at(99))), Some(99)),
        ] {
            s.end = end;
            let mut whole = Drain::new(&mut s, &[], Some(&ck), None);
            assert!(matches!(whole.read().unwrap(), Read::End));
            assert_eq!(whole.close().unwrap(), DrainEnd::Drained);
            assert_eq!(saved(&ck), kept);
        }
        s.image = RowImage::Partial {
            why: "MINIMAL".into(),
        };
        let err = Drain::new(&mut s, &[], None, None).close().unwrap_err();
        assert!(err.to_string().contains("MINIMAL"), "{err}");
    }

    /// A refused permit stops a read that would start a pass, every save and every acknowledgement; a pass under way is read on.
    #[test]
    fn a_refused_permit_keeps_the_position_where_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let ck = CheckpointFile(dir.path().join("ck"));
        let held = std::cell::Cell::new(true);
        let permit = || match held.get() {
            true => Ok(()),
            false => Err(test_anyhow!("lost")),
        };
        let mut s = stream(&[Some((1, true)), Some((2, true)), None]);
        let mut drain = Drain::new(&mut s, &[], Some(&ck), None).while_permitted(&permit);
        assert!(matches!(drain.read().unwrap(), Read::Change(_)));
        drain.commit(at(1));
        held.set(false);
        assert!(matches!(drain.read().unwrap(), Read::Change(_)));
        assert!(drain.save_last().is_err() && drain.ack().is_err());
        assert!(matches!(drain.read().unwrap(), Read::PassOver));
        assert!(drain.read().is_err());
        assert_eq!(saved(&ck), None);
        held.set(true);
        assert!(matches!(drain.read().unwrap(), Read::End));
        drain.commit(at(2));
        drain.save_last().unwrap();
        drain.ack().unwrap();
        held.set(false);
        assert!(drain.close().is_err(), "the frontier is a position too");
        assert_eq!(saved(&ck), Some(2));
        assert_eq!(s.acked, [at(2).json().clone()]);
    }

    /// The time `s` seconds ago.
    fn ago(s: u64) -> Option<Instant> {
        Instant::now().checked_sub(std::time::Duration::from_secs(s))
    }

    /// The count starts at the end of the log, once, and starts again from a change of the stream's own tables only.
    #[test]
    fn a_stream_is_silent_from_the_end_of_the_log_until_a_change_of_its_tables() {
        let own = ["s.t".to_string()];
        let other = ["s.other".to_string()];
        let ev = stream(&[Some((1, true))]).next().unwrap().change().unwrap();
        let mut q = Silence::default();
        q.heard(SourceType::Mysql, &own, &ev);
        assert!(q.since.is_none() && !q.is_over(), "still behind");
        q.caught_up();
        assert!(q.since.is_some() && !q.is_over());
        for (since, over) in [(ago(50), false), (ago(60), true)] {
            q.since = since;
            q.caught_up();
            q.heard(SourceType::Mysql, &other, &ev);
            assert_eq!((q.since, q.is_over()), (since, over));
        }
        q.heard(SourceType::Mysql, &own, &ev);
        assert!(!q.is_over(), "a change of its table");
        q.since = ago(60);
        q.heard(SourceType::Mysql, &[], &ev);
        assert!(!q.is_over(), "a stream of every table hears them all");
    }

    /// A stream that stays up is read through its pauses, and ended at one once its tables were silent for too long.
    #[test]
    fn a_waiting_stream_is_read_on_and_ends_once_it_was_silent_for_too_long() {
        let dir = tempfile::tempdir().unwrap();
        let ck = CheckpointFile(dir.path().join("ck"));
        let own = ["s.other".to_string()];
        let mut s = stream(&[None, Some((1, true)), None, Some((2, true)), None]);
        s.up = Some(false);
        let mut drain = Drain::new(&mut s, &own, Some(&ck), None);
        assert!(matches!(drain.read().unwrap(), Read::Change(ev) if ev.position == at(1)));
        assert!(drain.silence.since.is_none(), "still behind");
        drain.silence.since = ago(50);
        assert!(matches!(drain.read().unwrap(), Read::Change(ev) if ev.position == at(2)));
        drain.silence.since = ago(60);
        assert!(matches!(drain.read().unwrap(), Read::PassOver));
        assert!(matches!(drain.read().unwrap(), Read::End));
        drain.commit(at(2));
        drain.ack().unwrap();
        assert_eq!(drain.close().unwrap(), DrainEnd::Drained);
        assert_eq!((s.up, saved(&ck)), (None, Some(99)));
        let mut s = stream(&[None, Some((1, true))]);
        s.up = Some(true);
        let mut drain = Drain::new(&mut s, &own, None, None);
        drain.read().unwrap();
        assert!(
            drain.silence.since.is_some(),
            "a pause at the end starts the count"
        );
    }
}
