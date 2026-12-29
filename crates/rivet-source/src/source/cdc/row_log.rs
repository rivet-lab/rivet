//! The rows of one server answer as they came: the first in memory, the rest in a file, read back a portion at a time.

use std::collections::VecDeque;
use std::path::PathBuf;

use crate::error::Result;
use crate::source::cdc::PORTION;
use crate::source::cdc::spill::{SpillFile, SpillReader};
use crate::source::cdc::tx_buffer::TxTerms;

/// Rows being taken from the server, so the connection is free before the first of them is decoded.
pub struct RowLog {
    terms: &'static TxTerms,
    /// Where the rows past the memory limit go; `None` keeps all of them in memory.
    dir: Option<PathBuf>,
    /// The `(rows, bytes)` kept in memory.
    limit: (usize, usize),
    head: VecDeque<Vec<u8>>,
    bytes: usize,
    file: Option<SpillFile>,
}

impl RowLog {
    /// An empty log that keeps one portion in memory and the rest under `dir`.
    pub fn new(terms: &'static TxTerms, dir: Option<PathBuf>) -> Self {
        Self::with_limit(terms, dir, PORTION)
    }

    /// An empty log that keeps at most `limit` `(rows, bytes)` in memory.
    fn with_limit(terms: &'static TxTerms, dir: Option<PathBuf>, limit: (usize, usize)) -> Self {
        Self {
            terms,
            dir,
            limit,
            head: VecDeque::new(),
            bytes: 0,
            file: None,
        }
    }

    /// Keep one more row; a directory that cannot be used leaves the rows in memory, with a warning.
    pub fn push(&mut self, row: Vec<u8>) -> Result<()> {
        if let Some(file) = &mut self.file {
            return file.push(&row);
        }
        let full = self.head.len() >= self.limit.0 || self.bytes >= self.limit.1;
        if full && let Some(dir) = self.dir.take() {
            match SpillFile::create(&dir, self.terms.label) {
                Ok(mut file) => {
                    file.push(&row)?;
                    self.file = Some(file);
                    return Ok(());
                }
                Err(e) => log::warn!(target: "rivet::source::cdc::row_log",
                    "{} cdc: cannot write to {}: {e:#}; the changes read at once stay in memory",
                    self.terms.tag, dir.display()
                ),
            }
        }
        self.bytes += row.len();
        self.head.push_back(row);
        Ok(())
    }

    /// The rows taken, to be read once in their order.
    pub fn close(self) -> Result<LoggedRows> {
        let tail = self.file.map(SpillFile::into_reader).transpose()?;
        Ok(LoggedRows {
            taken: self.head.len() + tail.as_ref().map_or(0, SpillReader::len),
            head: self.head,
            tail,
        })
    }
}

/// The rows of a closed [`RowLog`] not read yet; its file goes with it.
pub struct LoggedRows {
    taken: usize,
    head: VecDeque<Vec<u8>>,
    tail: Option<SpillReader>,
}

impl LoggedRows {
    /// How many rows the server gave.
    pub fn taken(&self) -> usize {
        self.taken
    }

    /// Whether every row was read.
    pub fn is_empty(&self) -> bool {
        self.head.is_empty() && self.tail.as_ref().is_none_or(|t| t.remaining() == 0)
    }

    /// The next row, `None` after the last one.
    pub fn next_row(&mut self) -> Result<Option<Vec<u8>>> {
        match self.head.pop_front() {
            Some(row) => Ok(Some(row)),
            None => self
                .tail
                .as_mut()
                .and_then(SpillReader::next_record)
                .transpose(),
        }
    }

    /// The next portion of the rows; empty after the last one.
    pub fn portion(&mut self) -> Result<Vec<Vec<u8>>> {
        let mut rows = Vec::new();
        let mut bytes = 0;
        while rows.len() < PORTION.0
            && bytes < PORTION.1
            && let Some(row) = self.next_row()?
        {
            bytes += row.len();
            rows.push(row);
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use crate::source::cdc::PORTION;
    use crate::source::cdc::row_log::RowLog;
    use crate::source::cdc::tx_buffer::TxTerms;

    const TERMS: TxTerms = TxTerms {
        tag: "eng",
        subject: "one unit of work",
        unit: "unit",
        label: "eng-log",
        head: PORTION,
        repeats: "",
    };

    /// The number of files in `dir`.
    fn files(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    /// Rows past either limit go to one file, come back in order, and the file goes with the last reader.
    #[test]
    fn rows_past_the_limit_come_back_in_order_from_a_file() {
        let row = |i: u8| vec![i; 10];
        for (limit, on_disk) in [
            ((3, 1000), 1),
            ((1000, 30), 1),
            ((7, 70), 0),
            ((6, 1000), 1),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = RowLog::with_limit(&TERMS, Some(dir.path().into()), limit);
            for i in 0..7 {
                log.push(row(i)).unwrap();
            }
            assert_eq!(files(dir.path()), on_disk, "limit {limit:?}");
            assert!(log.head.len() <= limit.0 && log.bytes <= limit.1);
            let mut rows = log.close().unwrap();
            assert_eq!((rows.taken(), rows.is_empty()), (7, false));
            for i in 0..7 {
                assert!(!rows.is_empty(), "row {i} is left");
                assert_eq!(rows.next_row().unwrap(), Some(row(i)));
            }
            assert!(rows.is_empty() && rows.next_row().unwrap().is_none());
            drop(rows);
            assert_eq!(files(dir.path()), 0);
        }
    }

    /// Without a directory, or with one that cannot be made, every row stays in memory.
    #[test]
    fn rows_stay_in_memory_when_there_is_no_place_for_a_file() {
        let taken = tempfile::NamedTempFile::new().unwrap();
        for dir in [None, Some(taken.path().join("under-a-file"))] {
            let mut log = RowLog::with_limit(&TERMS, dir, (1, 1));
            for i in 0..4 {
                log.push(vec![i]).unwrap();
            }
            assert_eq!(log.head.len(), 4);
            assert_eq!(log.close().unwrap().portion().unwrap().len(), 4);
        }
    }

    /// A portion ends at its rows or at its bytes, and the last one holds what is left.
    #[test]
    fn a_portion_ends_at_its_rows_or_at_its_bytes() {
        let sizes = |rows: usize, bytes: usize| {
            let mut log = RowLog::new(&TERMS, None);
            for _ in 0..rows {
                log.push(vec![0; bytes]).unwrap();
            }
            let mut rows = log.close().unwrap();
            let portions = std::iter::from_fn(|| Some(rows.portion().unwrap().len()));
            portions.take(9).take_while(|n| *n > 0).collect::<Vec<_>>()
        };
        assert_eq!(sizes(PORTION.0 + 2, 1), [PORTION.0, 2]);
        assert_eq!(sizes(5, PORTION.1 / 2), [2, 2, 1]);
    }
}
