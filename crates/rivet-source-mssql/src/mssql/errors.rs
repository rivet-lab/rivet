//! What a SQL Server driver error means: its retry class, the socket error it keeps, the object it says is missing, a value it refused.

use crate::error::codes;
use crate::error::retry::{
    RetryClass, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_io_kind, final_number,
};
use crate::error::{AbsentObject, Code, Driver, FailureGroup, Result};

/// The reader of the errors of the `tiberius` driver.
pub(crate) static MSSQL: Driver = Driver {
    retry: |e| e.downcast_ref().and_then(classify_mssql_error),
    socket: |e| e.downcast_ref().and_then(socket_kind),
    absent: |e| number(e).and_then(mssql_absent),
    refuses_value: |e| number(e).is_some_and(mssql_refuses_a_value),
    group: |e| number(e).and_then(mssql_group),
};

/// The number the server gave the driver's error `e`.
fn number(e: &(dyn std::error::Error + 'static)) -> Option<u32> {
    e.downcast_ref::<tiberius::error::Error>()?.code()
}

/// Lift the driver's error into a coded anyhow one that keeps what it means.
pub(crate) trait Ms<T> {
    /// The value, or the driver's error as a failed query.
    fn ms(self) -> Result<T>;

    /// The value, or the driver's error under `code`.
    fn ms_as(self, code: &'static Code) -> Result<T>;
}

impl<T> Ms<T> for std::result::Result<T, tiberius::error::Error> {
    fn ms(self) -> Result<T> {
        self.ms_as(&codes::SOURCE_QUERY_FAILED)
    }

    fn ms_as(self, code: &'static Code) -> Result<T> {
        self.map_err(|e| anyhow::Error::met(code, &MSSQL, e))
    }
}

/// The class of a SQL Server error number: a deadlock victim (1205), a lock request (1222) and a wait for query memory (8645) that timed out clear on their own; any other number is final.
fn mssql_number_class(code: u32) -> Option<RetryClass> {
    match code {
        1205 | 1222 | 8645 => Some(TRANSIENT_SAME_CONN),
        _ => final_number(),
    }
}

/// The class of a SQL Server driver error: the server's own number, else the kind of the socket's error, where an unknown kind is a lost connection.
fn classify_mssql_error(err: &tiberius::error::Error) -> Option<RetryClass> {
    if let tiberius::error::Error::Server(token) = err {
        return mssql_number_class(token.code());
    }
    let kind = socket_kind(err)?;
    seeded!(
        "connection-cut-mid-row-not-retried",
        None,
        classify_io_kind(kind).or(Some(TRANSIENT_RECONNECT))
    )
}

/// The kind of the socket error the driver kept in `err`.
fn socket_kind(err: &tiberius::error::Error) -> Option<std::io::ErrorKind> {
    if let tiberius::error::Error::Io { kind, .. } = err {
        return Some(*kind);
    }
    None
}

/// Whether a SQL Server number refuses a value: 8114 (data type), 245 (value), 241 (date or time), 8115 (overflow).
fn mssql_refuses_a_value(code: u32) -> bool {
    matches!(code, 241 | 245 | 8114 | 8115)
}

/// The cause a SQL Server error number names (<https://learn.microsoft.com/sql/relational-databases/errors-events/database-engine-events-and-errors>).
fn mssql_group(code: u32) -> Option<FailureGroup> {
    FailureGroup::filed(
        &code,
        &[
            (&[1205], FailureGroup::Deadlock),
            (&[1222], FailureGroup::LockTimeout),
            (&[229, 230, 262, 297, 300, 916], FailureGroup::Privilege),
            (&[18456], FailureGroup::SourceAuth),
            (&[4060], FailureGroup::DatabaseNotFound),
            (&[1101, 1105, 9002], FailureGroup::DiskFull),
            (&[701, 802, 8645], FailureGroup::OutOfMemory),
        ],
    )
}

/// The object a SQL Server error number names as absent: "Invalid object name".
fn mssql_absent(code: u32) -> Option<AbsentObject> {
    (code == 208).then_some(AbsentObject::Relation)
}

#[cfg(test)]
mod tests {
    use crate::error::AbsentObject;
    use crate::error::retry::{
        PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_driver, classify_error,
    };
    use crate::mssql::errors::{MSSQL, mssql_absent, mssql_number_class, mssql_refuses_a_value};

    /// Only "Invalid object name" names an absent object.
    #[test]
    fn a_number_names_the_absent_object() {
        for (code, want) in [
            (208, Some(AbsentObject::Relation)),
            (207, None),
            (4060, None),
        ] {
            assert_eq!(mssql_absent(code), want, "{code}");
        }
    }

    /// A value-conversion refusal is told by the server's number, and its neighbours are not.
    #[test]
    fn a_value_conversion_is_recognised_by_its_number() {
        for code in [241, 245, 8114, 8115] {
            assert!(mssql_refuses_a_value(code), "{code}");
        }
        for code in [208, 242, 8113, 82450] {
            assert!(!mssql_refuses_a_value(code), "{code}");
        }
    }

    /// A SQL Server error is classed by the server's number or the socket's kind; a socket kind std does not name is a lost connection.
    #[test]
    fn a_sql_server_driver_error_is_classed_by_its_type() {
        use std::io::ErrorKind as K;
        use tiberius::error::Error as E;
        let io = |kind| E::Io {
            kind,
            message: "x".to_string(),
        };
        for kind in [
            K::ConnectionReset,
            K::UnexpectedEof,
            K::BrokenPipe,
            K::Other,
        ] {
            let err = anyhow::Error::uncoded_of(&MSSQL, io(kind));
            assert_eq!(classify_error(&err), TRANSIENT_RECONNECT, "{kind:?}");
            assert_eq!(
                classify_driver(&MSSQL, &io(kind)),
                TRANSIENT_RECONNECT,
                "{kind:?}"
            );
        }
        for refused in [
            io(K::InvalidData),
            E::Tls("connection reset".to_string()),
            E::Protocol("timed out".into()),
            E::Conversion("deadlock".into()),
        ] {
            assert_eq!(classify_driver(&MSSQL, &refused), PERMANENT, "{refused}");
        }
    }

    /// Each SQL Server number maps to its class by number, and one the table does not list is final.
    #[test]
    fn each_mssql_number_maps_to_its_class() {
        for code in [1205, 1222, 8645] {
            let class = mssql_number_class(code);
            assert_eq!(class, Some(TRANSIENT_SAME_CONN), "{code}");
        }
        for code in [
            0, 1, 102, 156, 206, 207, 208, 229, 230, 231, 1204, 1223, 4060, 18456,
        ] {
            assert_eq!(mssql_number_class(code), Some(PERMANENT), "{code}");
        }
    }

    /// The history files a failure under the cause its number names, and a neighbour of it under none.
    #[test]
    fn a_number_names_the_group_of_a_failure() {
        use crate::error::FailureGroup as G;
        use crate::mssql::errors::mssql_group;
        for (group, codes) in [
            (Some(G::Deadlock), &[1205][..]),
            (Some(G::LockTimeout), &[1222]),
            (Some(G::Privilege), &[229, 230, 262, 297, 300, 916]),
            (Some(G::SourceAuth), &[18456]),
            (Some(G::DatabaseNotFound), &[4060]),
            (Some(G::DiskFull), &[1101, 1105, 9002]),
            (Some(G::OutOfMemory), &[701, 802, 8645]),
            (None, &[0, 102, 207, 228, 1204, 1223]),
        ] {
            for code in codes {
                assert_eq!(mssql_group(*code), group, "{code}");
            }
        }
    }
}
