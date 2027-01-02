//! A log whose texts the driver cannot read, because their bytes are not UTF-8, and the form of it that the driver can.

use crate::error::Result;
use crate::source::oracle::Ora;

/// The characters of `SQL_REDO` one piece of its marked form holds: a character takes up to 4 bytes there, and a piece 4,000.
const PIECE: usize = 1_000;

/// The pieces that hold a whole row of `SQL_REDO`, up to 4,000 characters.
pub(super) const PIECES: usize = 4;

/// What the server puts in the place of bytes that are no character.
pub(super) const MARK: char = '\u{FFFD}';

/// The select expression of piece `i` of `SQL_REDO` with every broken character marked.
pub(super) fn marked_piece(i: usize) -> String {
    format!("TO_NCHAR(SUBSTR(SQL_REDO, {}, {PIECE}))", i * PIECE + 1)
}

/// The driver cannot read a text of the log: bytes of it are no character.
#[derive(Debug)]
pub(super) struct Unreadable;

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "oracle cdc: the redo log holds a text that is not valid in its character set"
        )
    }
}

/// What the driver read, or its failure marked [`Unreadable`] when it met bytes that are no character.
pub(super) fn legible<T>(read: std::result::Result<T, oracledb::Error>) -> Result<T> {
    let broken = matches!(&read, Err(e) if e.kind() == &oracledb::ErrorKind::InvalidEncodedString);
    let read = read.ora();
    match broken {
        true => read.map_err(|e| e.context(Unreadable)),
        false => read,
    }
}

#[cfg(test)]
mod tests {
    use crate::source::oracle::cdc::byte_text::{Unreadable, legible};

    /// Only a failure to read bytes as text asks for the marked form.
    #[test]
    fn only_bytes_that_are_no_text_are_unreadable() {
        let broken = String::from_utf8(vec![0xe9]).unwrap_err();
        let failed = |e: oracledb::Error| legible::<()>(Err(e)).unwrap_err();
        assert!(failed(broken.into()).is::<Unreadable>());
        assert!(!failed("x".parse::<u8>().unwrap_err().into()).is::<Unreadable>());
        assert_eq!(legible(Ok(7)).unwrap(), 7);
    }
}
