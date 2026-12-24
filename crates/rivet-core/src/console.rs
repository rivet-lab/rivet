//! What rivet prints for people: a reader that went away never stops the work, and a lost report is not silent.

use std::io::{self, ErrorKind, Write};
use std::sync::OnceLock;

/// The first failure to write to stdout that is not a reader closing the pipe.
static LOST: OnceLock<io::Error> = OnceLock::new();

/// Stdout for reports: a write to it never fails, and [`finish`] tells what was lost.
pub struct Stdout(io::StdoutLock<'static>);

pub fn stdout() -> Stdout {
    Stdout(io::stdout().lock())
}

/// `done`, or `all` once the failure is kept; an interrupted call is the caller's to repeat.
fn settle<T>(done: io::Result<T>, all: T, lost: &OnceLock<io::Error>) -> io::Result<T> {
    match done {
        Err(e) if e.kind() == ErrorKind::Interrupted => Err(e),
        Err(e) => {
            if e.kind() != ErrorKind::BrokenPipe
                || seeded!("closed-stdout-fails-the-command", true, false)
            {
                let _ = lost.set(e);
            }
            Ok(all)
        }
        ok => ok,
    }
}

impl Write for Stdout {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        settle(self.0.write(buf), buf.len(), &LOST)
    }

    fn flush(&mut self) -> io::Result<()> {
        settle(self.0.flush(), (), &LOST)
    }
}

/// Writes a line of a report to stdout.
pub fn out(text: std::fmt::Arguments<'_>) {
    let _ = stdout().write_fmt(text);
}

/// Writes to stderr; text nobody can read is dropped, as the logger drops it.
pub fn err(text: std::fmt::Arguments<'_>) {
    let _ = io::stderr().write_fmt(text);
}

/// Refuses a finished command whose report stdout did not take whole.
pub fn finish() -> crate::error::Result<()> {
    let _ = stdout().flush();
    match LOST.get() {
        Some(e) => Err(crate::error::coded(
            crate::error::codes::CLI_OUTPUT_UNWRITABLE,
            format!("the command finished, but its output could not be written to stdout: {e}"),
        )),
        None => Ok(()),
    }
}

/// `std::print!` that never panics.
#[macro_export]
macro_rules! print {
    ($($arg:tt)*) => { $crate::facade::console::out(::std::format_args!($($arg)*)) };
}

/// `std::println!` that never panics.
#[macro_export]
macro_rules! println {
    () => { $crate::facade::console::out(::std::format_args!("\n")) };
    ($($arg:tt)*) => { $crate::facade::console::out(::std::format_args!("{}\n", ::std::format_args!($($arg)*))) };
}

/// `std::eprint!` that never panics.
#[macro_export]
macro_rules! eprint {
    ($($arg:tt)*) => { $crate::facade::console::err(::std::format_args!($($arg)*)) };
}

/// `std::eprintln!` that never panics.
#[macro_export]
macro_rules! eprintln {
    () => { $crate::facade::console::err(::std::format_args!("\n")) };
    ($($arg:tt)*) => { $crate::facade::console::err(::std::format_args!("{}\n", ::std::format_args!($($arg)*))) };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(kind: ErrorKind) -> (io::Result<usize>, Option<ErrorKind>) {
        let lost = OnceLock::new();
        let settled = settle(Err(io::Error::from(kind)), 7, &lost);
        (settled, lost.get().map(io::Error::kind))
    }

    #[test]
    fn a_closed_reader_is_no_failure_and_a_full_disk_is_kept() {
        assert!(matches!(kept(ErrorKind::BrokenPipe), (Ok(7), None)));
        assert!(matches!(
            kept(ErrorKind::StorageFull),
            (Ok(7), Some(ErrorKind::StorageFull))
        ));
        assert!(matches!(kept(ErrorKind::Interrupted), (Err(_), None)));
        let lost = OnceLock::new();
        assert!(matches!(settle(Ok(3), 7, &lost), Ok(3)));
    }
}
