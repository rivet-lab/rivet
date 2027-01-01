//! What rivet prints for people: a reader that went away never stops the work, and a lost report is not silent.

use std::io::{self, ErrorKind, Write};
use std::sync::OnceLock;

/// The first failure to write to stdout that is not a reader closing the pipe.
static LOST: OnceLock<io::Error> = OnceLock::new();

/// Stdout for reports: a write to it never fails, and [`finish`] tells what was lost.
pub struct Stdout<W = io::StdoutLock<'static>> {
    to: W,
    lost: &'static OnceLock<io::Error>,
}

pub fn stdout() -> Stdout {
    Stdout {
        to: io::stdout().lock(),
        lost: &LOST,
    }
}

/// `done`, or `all` once the failure is kept; an interrupted call is the caller's to repeat.
fn settle<T>(done: io::Result<T>, all: T, lost: &OnceLock<io::Error>) -> io::Result<T> {
    match done {
        Err(e) if e.kind() == ErrorKind::Interrupted => Err(e),
        Err(e) => {
            if e.kind() != ErrorKind::BrokenPipe
                || seeded!("closed-stdout-fails-the-command", true, false)
            {
                lost.get_or_init(|| e);
            }
            Ok(all)
        }
        ok => ok,
    }
}

impl<W: Write> Write for Stdout<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        settle(self.to.write(buf), buf.len(), self.lost)
    }

    fn flush(&mut self) -> io::Result<()> {
        settle(self.to.flush(), (), self.lost)
    }
}

/// Writes a line of a report to stdout; [`finish`] tells what was lost.
pub fn out(text: std::fmt::Arguments<'_>) {
    report(|to| to.write_fmt(text));
}

/// Renders a report to stdout; [`finish`] tells what was lost.
pub fn report(render: impl FnOnce(&mut Stdout) -> io::Result<()>) {
    let Ok(()) = render(&mut stdout()) else {
        return;
    };
}

/// Writes to stderr; text nobody can read is dropped, as the logger drops it.
pub fn err(text: std::fmt::Arguments<'_>) {
    let Ok(()) = io::stderr().write_fmt(text) else {
        return;
    };
}

/// Refuses a finished command whose report stdout did not take whole.
pub fn finish() -> crate::error::Result<()> {
    report(io::Write::flush);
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
    use crate::console::{LOST, Stdout, settle};
    use std::io;
    use std::io::{ErrorKind, Write};
    use std::sync::OnceLock;

    /// A disk with no room left.
    struct Full;

    impl Write for Full {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(ErrorKind::StorageFull.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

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

    #[test]
    fn a_report_the_disk_refuses_only_at_the_flush_is_kept() {
        static KEPT: OnceLock<io::Error> = OnceLock::new();
        let mut report = Stdout {
            to: io::BufWriter::new(Full),
            lost: &KEPT,
        };
        report.write_all(b"no line end").unwrap();
        assert!(KEPT.get().is_none());
        report.flush().unwrap();
        assert_eq!(
            KEPT.get().map(io::Error::kind),
            Some(ErrorKind::StorageFull)
        );
    }

    /// The child of [`both_outputs_are_written`]: it prints, and loses nothing.
    #[test]
    fn a_note_on_each_output() {
        crate::println!("to stdout");
        crate::eprintln!("to stderr");
        assert_eq!(LOST.get().map(io::Error::kind), None);
    }

    #[test]
    fn both_outputs_are_written() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "console::tests::a_note_on_each_output"])
            .output()
            .unwrap();
        assert!(String::from_utf8_lossy(&child.stdout).contains("to stdout\n"));
        assert_eq!(String::from_utf8_lossy(&child.stderr), "to stderr\n");
    }
}
