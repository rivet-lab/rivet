//! One peek of a slot: its rows taken from the server at once, then decoded a portion at a time.

use crate::error::Result;
use crate::scalar::to_usize;
use crate::source::cdc::row_log::{LoggedRows, RowLog};
use crate::source::postgres::cdc::TX_TERMS;
use crate::source::postgres::cdc::spill::{encode_wire_row, wire_frame};
use postgres::fallible_iterator::FallibleIterator as _;
use postgres::{Row, RowIter};
use std::collections::VecDeque;
use std::path::PathBuf;

/// What one row of a peek asks of the drain.
pub(in crate::source::postgres) enum Step {
    /// Read on.
    Next,
    /// A transaction has its tail on disk: nothing more is held until it is handed out.
    HandOut,
    /// The drain ends here, whatever the peek still holds.
    Stop,
}

/// A peek being decoded; `T` is a row's payload as its plugin writes it.
pub(in crate::source::postgres) struct Peek<T> {
    rows: LoggedRows,
    /// The decoded rows not looked at yet.
    pub(in crate::source::postgres) portion: VecDeque<(String, T)>,
    /// Whether the slot may hold more than the peek took.
    pub(in crate::source::postgres) full: bool,
    /// The last commit handed out before this peek.
    pub(in crate::source::postgres) before: u64,
}

impl<T> Peek<T> {
    /// The `rows` of a peek asked for `limit` of them, after the commit `before`.
    pub(in crate::source::postgres) fn of(rows: LoggedRows, limit: i32, before: u64) -> Self {
        Self {
            full: rows.taken() >= to_usize(limit.unsigned_abs()),
            rows,
            portion: VecDeque::new(),
            before,
        }
    }

    /// The next rows, their payloads given to `read`; a peek that is over has none and is refused.
    pub(in crate::source::postgres) fn next_rows(
        &mut self,
        mut read: impl FnMut(&str, &[u8]) -> Result<T>,
    ) -> Result<Vec<(String, T)>> {
        let rows = self.rows.portion()?;
        refuse_no_rows(&rows)?;
        rows.iter()
            .map(|rec| {
                let (lsn, data) = wire_frame(rec)?;
                let read = read(&lsn, data)?;
                Ok((lsn, read))
            })
            .collect()
    }

    /// Take the next `rows` in hand.
    pub(in crate::source::postgres) fn refill(&mut self, rows: Vec<(String, T)>) -> Result<()> {
        refuse_no_rows(&rows)?;
        self.portion = rows.into();
        Ok(())
    }

    /// Whether every row was looked at.
    pub(in crate::source::postgres) fn is_over(&self) -> bool {
        self.portion.is_empty() && self.rows.is_empty()
    }

    /// The position of the first row ahead that is a commit, by `is_commit`; the rows up to it are passed over.
    pub(in crate::source::postgres) fn commit_ahead(
        &mut self,
        read: impl Fn(&[u8]) -> Result<T>,
        is_commit: impl Fn(&T) -> bool,
    ) -> Result<Option<String>> {
        while let Some((lsn, row)) = self.portion.pop_front() {
            if is_commit(&row) {
                return Ok(Some(lsn));
            }
        }
        while let Some(rec) = self.rows.next_row()? {
            let (lsn, data) = wire_frame(&rec)?;
            if is_commit(&read(data)?) {
                return Ok(Some(lsn));
            }
        }
        Ok(None)
    }
}

/// Refuse a portion without `rows`: a drain that asks again would never end.
fn refuse_no_rows<R>(rows: &[R]) -> Result<()> {
    if rows.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_SOURCE_INVARIANT,
            "pg cdc: a peek with rows left gave none"
        );
    }
    Ok(())
}

/// Take every row `(lsn, payload)` of a peek off the connection, what passes one portion into a file under `dir`.
pub(in crate::source::postgres) fn take_rows(
    mut rows: RowIter<'_>,
    dir: Option<PathBuf>,
    payload: for<'r> fn(&'r Row) -> &'r [u8],
) -> std::result::Result<Result<LoggedRows>, postgres::Error> {
    let mut log = RowLog::new(&TX_TERMS, seeded!("pg-peek-held-in-memory", None, dir));
    while let Some(row) = rows.next()? {
        if let Err(e) = log.push(encode_wire_row(row.get(0), payload(&row))) {
            return Ok(Err(e));
        }
    }
    Ok(log.close())
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::PORTION;
    use crate::source::postgres::cdc::peek::Peek;
    use crate::source::postgres::cdc::peek_of;
    use crate::source::postgres::cdc::spill::wire_text;

    /// A peek of `n` rows at `0/1`, `0/2` and so on, whose payloads are the positions.
    fn peek(n: usize) -> Peek<String> {
        let row = |i: usize| (format!("0/{i:X}"), format!("0/{i:X}").into_bytes());
        peek_of((1..=n).map(row).collect(), 10, 7)
    }

    /// Put the next portion of `peek` in hand.
    fn refill(peek: &mut Peek<String>) {
        let rows = peek.next_rows(|_, data| wire_text(data)).unwrap();
        peek.refill(rows).unwrap();
    }

    /// A peek is over when neither its file nor its hand holds a row, and it is not asked for more.
    #[test]
    fn a_peek_is_over_after_its_last_row_and_not_before() {
        assert!(peek(0).is_over());
        let mut two = peek(2);
        assert!(!two.is_over(), "rows wait in the log");
        refill(&mut two);
        assert_eq!(two.portion.pop_front(), Some(("0/1".into(), "0/1".into())));
        assert!(!two.is_over(), "a row waits in hand");
        two.portion.clear();
        assert!(two.is_over());
        assert!(two.next_rows(|_, data| wire_text(data)).is_err());
        assert!(two.refill(Vec::new()).is_err());
    }

    /// A peek that gave as many rows as it was asked for may have left some.
    #[test]
    fn a_peek_is_full_from_the_rows_asked_for() {
        assert_eq!([9, 10, 11].map(|n| peek(n).full), [false, true, true]);
        assert_eq!(peek(1).before, 7);
    }

    /// The commit ahead is found in hand and past the portion in hand, and none is reported when none is left.
    #[test]
    fn the_commit_ahead_is_found_in_hand_and_past_it() {
        let last = PORTION.0 + 3;
        for (at, found) in [(2, true), (last, true), (last + 1, false)] {
            let mut peek = peek(last);
            refill(&mut peek);
            let commit = format!("0/{at:X}");
            let ahead = peek.commit_ahead(wire_text, |row| *row == commit).unwrap();
            assert_eq!(ahead, found.then_some(commit));
        }
    }
}
