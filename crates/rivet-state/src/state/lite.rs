//! A failure of the SQLite state: its code, and whether another attempt can pass.

use crate::error::retry::RetryClass;
use crate::error::{Driver, FailureGroup, NO_DRIVER, Result, codes};
use rusqlite::ErrorCode;

/// How to read a SQLite error of the state.
static SQLITE: Driver = Driver {
    retry: classify,
    group,
    ..NO_DRIVER
};

/// Another connection holds the file, or its disk is full: neither is of the command, as on PostgreSQL; what any other SQLite error says is not told here.
fn classify(e: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
    let e = e.downcast_ref::<rusqlite::Error>()?;
    (held(e) || full(e)).then_some(RetryClass::Transient {
        needs_reconnect: false,
        extra_delay_ms: 0,
    })
}

/// The cause a SQLite error of the state names: a lock another connection holds, or a full disk.
fn group(e: &(dyn std::error::Error + 'static)) -> Option<FailureGroup> {
    let e = e.downcast_ref::<rusqlite::Error>()?;
    match held(e) {
        true => Some(FailureGroup::LockTimeout),
        false => full(e).then_some(FailureGroup::DiskFull),
    }
}

/// Whether SQLite gave up on a lock another connection holds.
pub(super) fn held(e: &rusqlite::Error) -> bool {
    seeded!(
        "locked-state-file-not-retryable",
        false,
        matches!(
            e.sqlite_error_code(),
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
        )
    )
}

/// Whether the disk under the state file is full.
fn full(e: &rusqlite::Error) -> bool {
    seeded!(
        "full-state-disk-not-retryable",
        false,
        e.sqlite_error_code() == Some(ErrorCode::DiskFull)
    )
}

/// The result of a statement on the SQLite state.
pub(super) trait Lite<T> {
    /// The value, or the driver's error as a failure of the state database.
    fn lite(self) -> Result<T>;
}

impl<T> Lite<T> for rusqlite::Result<T> {
    fn lite(self) -> Result<T> {
        self.map_err(failed)
    }
}

/// `e` as a failure of the state database, with who to look for when another program holds it.
pub(super) fn failed(e: rusqlite::Error) -> anyhow::Error {
    let waited = held(&e);
    let e = anyhow::Error::met(&codes::STATE_BACKEND_FAILED, &SQLITE, e);
    if !waited {
        return e;
    }
    e.context(format!(
        "state: another program held the SQLite state database for more than {} s; close it or \
         wait for it, then run again",
        crate::state::SQLITE_BUSY_TIMEOUT_MS / 1000
    ))
}

#[cfg(test)]
mod tests {
    use crate::state::lite::Lite;

    /// A statement a held lock stopped is retryable and says who to look for, one a full disk stopped is retryable; any other SQLite failure is final.
    #[test]
    fn a_lock_another_program_holds_is_retryable_and_any_other_failure_is_not() {
        use crate::error::FailureGroup::{DiskFull, LockTimeout};
        for (code, held, exit, group) in [
            (rusqlite::ffi::SQLITE_BUSY, true, 2, Some(LockTimeout)),
            (rusqlite::ffi::SQLITE_LOCKED, true, 2, Some(LockTimeout)),
            (rusqlite::ffi::SQLITE_FULL, false, 2, Some(DiskFull)),
            (rusqlite::ffi::SQLITE_CONSTRAINT, false, 1, None),
        ] {
            let met = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None);
            let e = Err::<(), _>(met).lite().unwrap_err();
            crate::error::assert_coded(&e, "RIVET_STATE_BACKEND_FAILED", exit);
            assert_eq!(crate::error::failure_group(&e), group, "{e:#}");
            let said = format!("{e:#}").contains("another program held the SQLite state");
            assert_eq!(said, held, "{e:#}");
        }
    }
}
