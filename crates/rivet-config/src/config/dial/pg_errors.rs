//! What a PostgreSQL driver error means: its retry class, the relation it says is missing, a value it refused.

use crate::error::codes;
use crate::error::retry::{
    PERMANENT, RetryClass, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_wire_io, transient,
};
use crate::error::{AbsentObject, Code, Driver, FailureGroup, Result};

/// The reader of the errors of the `postgres` driver.
pub static POSTGRES: Driver = Driver {
    retry: |e| {
        e.downcast_ref::<postgres::Error>()
            .and_then(classify_pg_error)
    },
    socket: |_| None,
    absent: |e| {
        (e.downcast_ref::<postgres::Error>()?.code()
            == Some(&postgres::error::SqlState::UNDEFINED_TABLE))
        .then_some(AbsentObject::Relation)
    },
    refuses_value: |e| {
        e.downcast_ref::<postgres::Error>()
            .is_some_and(refuses_a_value)
    },
    group: |e| pg_group(e.downcast_ref::<postgres::Error>()?.code()?),
};

/// Lift the driver's error into a coded anyhow one that keeps what it means.
pub trait Pg<T> {
    /// The value, or the driver's error as a failed query.
    fn pg(self) -> Result<T>;

    /// The value, or the driver's error under `code`.
    fn pg_as(self, code: &'static Code) -> Result<T>;
}

impl<T> Pg<T> for std::result::Result<T, postgres::Error> {
    fn pg(self) -> Result<T> {
        self.pg_as(&codes::SOURCE_QUERY_FAILED)
    }

    fn pg_as(self, code: &'static Code) -> Result<T> {
        self.map_err(|e| anyhow::Error::met(code, &POSTGRES, e))
    }
}

/// The class of a PostgreSQL driver error: the server's SQLSTATE, else the state of its connection.
fn classify_pg_error(pg: &postgres::Error) -> Option<RetryClass> {
    if let Some(db) = pg.as_db_error() {
        return Some(classify_pg_sqlstate(db.code()));
    }
    if pg.is_closed() {
        return Some(TRANSIENT_RECONNECT);
    }
    classify_wire_io(pg)
}

/// Classify a Postgres SQLSTATE code (<https://www.postgresql.org/docs/current/errcodes-appendix.html>).
fn classify_pg_sqlstate(code: &postgres::error::SqlState) -> RetryClass {
    use postgres::error::SqlState;

    // Class 08: connection exception
    if code.code().starts_with("08") {
        return TRANSIENT_RECONNECT;
    }

    if *code == SqlState::ADMIN_SHUTDOWN
        || *code == SqlState::CRASH_SHUTDOWN
        || *code == SqlState::CANNOT_CONNECT_NOW
    {
        return transient(true, 15_000);
    }

    if *code == SqlState::TOO_MANY_CONNECTIONS {
        return transient(true, 15_000);
    }

    if *code == SqlState::T_R_SERIALIZATION_FAILURE {
        return transient(false, 1_000);
    }
    if *code == SqlState::T_R_DEADLOCK_DETECTED {
        return transient(false, 1_000);
    }

    if *code == SqlState::LOCK_NOT_AVAILABLE {
        return TRANSIENT_SAME_CONN;
    }

    if *code == SqlState::QUERY_CANCELED {
        return PERMANENT;
    }

    // Class 53: insufficient resources
    if code.code().starts_with("53") {
        return transient(false, 5_000);
    }

    // Class 28: invalid authorization
    if code.code().starts_with("28") {
        return PERMANENT;
    }

    // Class 42: syntax error or access rule violation
    if code.code().starts_with("42") {
        return PERMANENT;
    }

    PERMANENT
}

/// The cause a SQLSTATE names; the server gives a statement over its time limit and one cancelled by hand the same state.
fn pg_group(code: &postgres::error::SqlState) -> Option<FailureGroup> {
    use postgres::error::SqlState;
    FailureGroup::filed(
        code,
        &[
            (&[SqlState::T_R_DEADLOCK_DETECTED], FailureGroup::Deadlock),
            (&[SqlState::LOCK_NOT_AVAILABLE], FailureGroup::LockTimeout),
            (&[SqlState::QUERY_CANCELED], FailureGroup::StatementTimeout),
            (&[SqlState::INSUFFICIENT_PRIVILEGE], FailureGroup::Privilege),
            (
                &[
                    SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
                    SqlState::INVALID_PASSWORD,
                ],
                FailureGroup::SourceAuth,
            ),
            (
                &[SqlState::UNDEFINED_DATABASE],
                FailureGroup::DatabaseNotFound,
            ),
            (&[SqlState::DISK_FULL], FailureGroup::DiskFull),
            (&[SqlState::OUT_OF_MEMORY], FailureGroup::OutOfMemory),
        ],
    )
}

/// Whether the server's SQLSTATE refuses to convert a value.
fn refuses_a_value(pg: &postgres::Error) -> bool {
    use postgres::error::SqlState;
    pg.code().is_some_and(|code| {
        [
            SqlState::INVALID_TEXT_REPRESENTATION,
            SqlState::INVALID_DATETIME_FORMAT,
            SqlState::DATETIME_FIELD_OVERFLOW,
            SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
        ]
        .contains(code)
    })
}

#[cfg(test)]
mod tests {
    use crate::config::dial::pg_errors::{POSTGRES, classify_pg_sqlstate};
    use crate::error::retry::{
        PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_error, transient,
    };

    /// A PostgreSQL driver error is told by the server's SQLSTATE, and one without it by its closed connection.
    #[test]
    fn a_pg_driver_error_is_told_by_its_sqlstate_or_its_closed_connection() {
        use crate::test_stub::pg_wire::{Answer, answering_server, recording_server};
        let met = |url: String, reads: usize| {
            let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connected");
            let mut last = None;
            for _ in 0..reads {
                last = client.query("SELECT 1", &[]).err();
            }
            classify_error(&anyhow::Error::uncoded_of(
                &POSTGRES,
                last.expect("the read fails"),
            ))
        };
        let (deadlock, _queries) = answering_server(Answer::Error("40P01"));
        assert_eq!(met(deadlock, 1), transient(false, 1_000));
        let (gone, _queries) = recording_server();
        assert_eq!(met(gone, 2), TRANSIENT_RECONNECT);
    }

    /// 55P03 lock_timeout and 40P01 deadlock are transient, 57014 statement_timeout is permanent.
    #[test]
    fn pg_sqlstate_lock_timeout_transient_but_statement_timeout_permanent() {
        use postgres::error::SqlState;
        assert_eq!(
            classify_pg_sqlstate(&SqlState::LOCK_NOT_AVAILABLE),
            TRANSIENT_SAME_CONN,
            "PG 55P03 lock_timeout must stay retryable"
        );
        assert_eq!(
            classify_pg_sqlstate(&SqlState::QUERY_CANCELED),
            PERMANENT,
            "PG 57014 statement_timeout must not be retried"
        );
        assert!(
            classify_pg_sqlstate(&SqlState::T_R_DEADLOCK_DETECTED).is_transient(),
            "PG 40P01 deadlock must stay retryable"
        );
    }

    /// Each server-shutdown SQLSTATE reconnects after the long delay, on its own.
    #[test]
    fn each_pg_shutdown_sqlstate_reconnects_after_a_delay() {
        use postgres::error::SqlState;
        for code in [
            SqlState::ADMIN_SHUTDOWN,
            SqlState::CRASH_SHUTDOWN,
            SqlState::CANNOT_CONNECT_NOW,
        ] {
            assert_eq!(
                classify_pg_sqlstate(&code),
                transient(true, 15_000),
                "{code:?}"
            );
        }
    }

    /// Only 57014 is the duration cancel; a resource SQLSTATE past it keeps its own class.
    #[test]
    fn only_query_canceled_is_permanent_among_late_pg_states() {
        use postgres::error::SqlState;
        assert_eq!(classify_pg_sqlstate(&SqlState::QUERY_CANCELED), PERMANENT);
        assert_eq!(
            classify_pg_sqlstate(&SqlState::DISK_FULL),
            transient(false, 5_000)
        );
        for code in [SqlState::CONNECTION_EXCEPTION, SqlState::CONNECTION_FAILURE] {
            assert_eq!(classify_pg_sqlstate(&code), TRANSIENT_RECONNECT, "{code:?}");
        }
    }

    /// The history files a failure under the cause its SQLSTATE names, and another state under none.
    #[test]
    fn a_sqlstate_names_the_group_of_a_failure() {
        use crate::config::dial::pg_errors::pg_group;
        use crate::error::FailureGroup as G;
        for (state, want) in [
            ("40P01", Some(G::Deadlock)),
            ("55P03", Some(G::LockTimeout)),
            ("57014", Some(G::StatementTimeout)),
            ("42501", Some(G::Privilege)),
            ("28000", Some(G::SourceAuth)),
            ("28P01", Some(G::SourceAuth)),
            ("3D000", Some(G::DatabaseNotFound)),
            ("53100", Some(G::DiskFull)),
            ("53200", Some(G::OutOfMemory)),
            ("40001", None),
            ("42703", None),
            ("57P01", None),
        ] {
            let code = postgres::error::SqlState::from_code(state);
            assert_eq!(pg_group(&code), want, "{state}");
        }
    }
}
