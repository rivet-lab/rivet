//! The cause the run history groups a failure by, told by types, server numbers and codes, never by words.

use crate::error::retry::opendal_error;
use crate::error::{AbsentObject, CodedError, codes};

use anyhow::Driver;
pub use anyhow::FailureGroup;

/// The cause of `err`: its failed connect, what a coded stop kept, the first link of the chain that names one, its code, else a lost connection.
pub fn failure_group(err: &anyhow::Error) -> Option<FailureGroup> {
    let connect =
        crate::error::connect_failure(err).or_else(|| crate::error::store_connect_failure(err));
    if let Some(failed) = connect {
        return failed.group();
    }
    let driver = crate::error::driver_of(err);
    err.downcast_ref::<CodedError>()
        .and_then(CodedError::group)
        .or_else(|| err.chain().find_map(|e| of_link(driver, e)))
        .or_else(|| of_store(err))
        .or_else(|| crate::error::absent_object(err).map(of_absent))
        .or_else(|| of_code(crate::error::registered_code(err)?.id))
        .or_else(|| {
            let class = crate::error::retry::classify_error(err);
            class.needs_reconnect().then_some(FailureGroup::Connection)
        })
}

/// The cause of the borrowed error `err` of `driver`.
pub(crate) fn group_of_driver(
    driver: &Driver,
    err: &(dyn std::error::Error + 'static),
) -> Option<FailureGroup> {
    std::iter::successors(Some(err), |e| e.source())
        .find_map(|e| of_link(driver, e).or_else(|| (driver.absent)(e).map(of_absent)))
        .or_else(|| {
            let class = crate::error::retry::classify_driver(driver, err);
            class.needs_reconnect().then_some(FailureGroup::Connection)
        })
}

/// The cause one link of an error chain names by its own number or kind.
fn of_link(driver: &Driver, e: &(dyn std::error::Error + 'static)) -> Option<FailureGroup> {
    if let Some(coded) = e.downcast_ref::<CodedError>() {
        return coded.group();
    }
    (driver.group)(e).or_else(|| of_io(crate::error::retry::socket_kind(driver, e)?))
}

/// The cause an I/O error kind names when it is not a lost connection.
fn of_io(kind: std::io::ErrorKind) -> Option<FailureGroup> {
    use std::io::ErrorKind;
    match kind == ErrorKind::StorageFull || kind == ErrorKind::QuotaExceeded {
        true => Some(FailureGroup::DiskFull),
        false if kind == ErrorKind::OutOfMemory => Some(FailureGroup::OutOfMemory),
        false => (kind == ErrorKind::PermissionDenied).then_some(FailureGroup::Privilege),
    }
}

/// The cause the first object-store answer in the chain of `err` names by its kind.
fn of_store(err: &anyhow::Error) -> Option<FailureGroup> {
    let kind = err.chain().find_map(opendal_error)?.kind();
    if kind == opendal::ErrorKind::PermissionDenied {
        return Some(FailureGroup::Privilege);
    }
    (kind == opendal::ErrorKind::NotFound).then_some(FailureGroup::RelationNotFound)
}

/// The cause an absent object is.
fn of_absent(object: AbsentObject) -> FailureGroup {
    match object {
        AbsentObject::Relation => FailureGroup::RelationNotFound,
        AbsentObject::Database => FailureGroup::DatabaseNotFound,
    }
}

/// The cause a registered code names by itself.
fn of_code(id: &str) -> Option<FailureGroup> {
    [
        (
            codes::SOURCE_STATEMENT_TIMEOUT,
            FailureGroup::StatementTimeout,
        ),
        (codes::STATE_LOCK_TIMEOUT, FailureGroup::LockTimeout),
        (codes::RUN_SCHEMA_DRIFT, FailureGroup::SchemaDrift),
        (
            codes::SOURCE_COLUMNS_CHANGED_UNDER_READ,
            FailureGroup::SchemaDrift,
        ),
        (
            codes::SOURCE_TABLE_NOT_FOUND,
            FailureGroup::RelationNotFound,
        ),
        (
            codes::SOURCE_COLLECTION_NOT_FOUND,
            FailureGroup::RelationNotFound,
        ),
        (
            codes::DEST_CONTAINER_NOT_FOUND,
            FailureGroup::RelationNotFound,
        ),
    ]
    .into_iter()
    .find_map(|(code, group)| (code.id == id).then_some(group))
}

#[cfg(test)]
mod tests {
    use crate::error::group::{FailureGroup, failure_group};
    use crate::error::{CodedError, StatementDurationTimeout, coded, coded_flat, codes, recoded};
    use anyhow::Driver;
    use std::io::ErrorKind;

    /// The reader of a server whose every error is a deadlock.
    static LOCKED: Driver = Driver {
        group: |e| e.is::<std::fmt::Error>().then_some(FailureGroup::Deadlock),
        ..anyhow::NO_DRIVER
    };

    /// An error of that server.
    fn deadlock() -> anyhow::Error {
        anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &LOCKED, std::fmt::Error)
    }

    /// The cause a server's number names survives every wrapper, and a text that quotes it names none.
    #[test]
    fn a_stop_keeps_the_group_of_its_cause() {
        let group = Some(FailureGroup::Deadlock);
        assert_eq!(failure_group(&deadlock().context("export 'orders'")), group);
        let flat = coded_flat(codes::SOURCE_QUERY_FAILED, deadlock());
        assert_eq!(failure_group(&flat), group);
        let unit = recoded(&flat, codes::RUN_UNITS_FAILED, "chunk 3").context("2 chunks failed");
        assert_eq!(failure_group(&unit), group);
        let over = deadlock().context(CodedError::new(codes::RUN_UNITS_FAILED, "x"));
        assert_eq!(failure_group(&over), group);
        let quoted = coded(
            codes::RUN_UNITS_FAILED,
            "deadlock; permission denied; no space left",
        );
        assert_eq!(failure_group(&quoted), None);
    }

    /// An I/O error is filed by its kind: a full disk, a denied path, no memory, a lost connection, and nothing for a missing file.
    #[test]
    fn an_io_error_is_filed_by_its_kind() {
        for (kind, group) in [
            (ErrorKind::StorageFull, Some(FailureGroup::DiskFull)),
            (ErrorKind::QuotaExceeded, Some(FailureGroup::DiskFull)),
            (ErrorKind::OutOfMemory, Some(FailureGroup::OutOfMemory)),
            (ErrorKind::PermissionDenied, Some(FailureGroup::Privilege)),
            (ErrorKind::ConnectionReset, Some(FailureGroup::Connection)),
            (ErrorKind::BrokenPipe, Some(FailureGroup::Connection)),
            (ErrorKind::NotFound, None),
        ] {
            let err = crate::error::coded_io(codes::RUN_PART_NOT_WRITTEN, "x", kind.into());
            assert_eq!(failure_group(&err), group, "{kind:?}");
            let flat = recoded(&err, codes::RUN_UNITS_FAILED, "a unit");
            assert_eq!(failure_group(&flat), group, "{kind:?}");
        }
    }

    /// A store's answer is filed by its kind through the context layers, and its words name nothing.
    #[test]
    fn a_store_answer_is_filed_by_its_kind() {
        use opendal::ErrorKind;
        for (kind, group) in [
            (ErrorKind::PermissionDenied, Some(FailureGroup::Privilege)),
            (ErrorKind::NotFound, Some(FailureGroup::RelationNotFound)),
            (ErrorKind::Unexpected, None),
        ] {
            let answer = opendal::Error::new(kind, "status: 403 not found");
            let err = anyhow::Error::uncoded(answer).context("probe");
            assert_eq!(failure_group(&err), group, "{kind:?}");
        }
    }

    /// A stop rivet raises itself is filed by its code.
    #[test]
    fn a_code_names_the_group_of_a_stop_of_rivet() {
        let limit: anyhow::Error = StatementDurationTimeout::of("dwh", 5).into();
        assert_eq!(failure_group(&limit), Some(FailureGroup::StatementTimeout));
        let drift = coded(codes::RUN_SCHEMA_DRIFT, "x");
        assert_eq!(failure_group(&drift), Some(FailureGroup::SchemaDrift));
        let gone = coded(codes::SOURCE_TABLE_NOT_FOUND, "x");
        assert_eq!(failure_group(&gone), Some(FailureGroup::RelationNotFound));
        let config = coded(codes::CONFIG_NO_EXPORTS, "x");
        assert_eq!(failure_group(&config), None);
    }
}
