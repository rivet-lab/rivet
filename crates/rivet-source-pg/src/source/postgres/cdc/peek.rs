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

    /// The next rows, their payloads given to `read`; empty after the last one.
    pub(in crate::source::postgres) fn next_rows(
        &mut self,
        mut read: impl FnMut(&str, &[u8]) -> Result<T>,
    ) -> Result<Vec<(String, T)>> {
        let rows = self.rows.portion()?;
        rows.iter()
            .map(|rec| {
                let (lsn, data) = wire_frame(rec)?;
                let read = read(&lsn, data)?;
                Ok((lsn, read))
            })
            .collect()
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
