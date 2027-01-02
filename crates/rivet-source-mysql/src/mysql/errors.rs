//! What a MySQL driver error means: its retry class, the socket error it keeps, the object it says is missing.

use crate::error::codes;
use crate::error::retry::{
    RetryClass, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_io_kind, classify_wire_io,
    final_number, transient,
};
use crate::error::{AbsentObject, Code, Driver, FailureGroup, Result};

/// The reader of the errors of the `mysql` driver.
pub(crate) static MYSQL: Driver = Driver {
    retry: |e| e.downcast_ref().and_then(classify_mysql_error),
    socket: |e| e.downcast_ref().and_then(socket_kind),
    absent: |e| e.downcast_ref().and_then(mysql_absent),
    refuses_value: |_| false,
    group: |e| e.downcast_ref().and_then(mysql_group),
};

/// Lift the driver's error into a coded anyhow one that keeps what it means.
pub(crate) trait My<T> {
    /// The value, or the driver's error as a failed query.
    fn my(self) -> Result<T>;

    /// The value, or the driver's error under `code`.
    fn my_as(self, code: &'static Code) -> Result<T>;
}

impl<T> My<T> for std::result::Result<T, mysql::Error> {
    fn my(self) -> Result<T> {
        self.my_as(&codes::SOURCE_QUERY_FAILED)
    }

    fn my_as(self, code: &'static Code) -> Result<T> {
        self.map_err(|e| anyhow::Error::met(code, &MYSQL, e))
    }
}

/// The kind of the socket error the driver kept in `my`.
fn socket_kind(my: &mysql::Error) -> Option<std::io::ErrorKind> {
    use mysql::error::DriverError;
    if let mysql::Error::IoError(io) = my {
        return Some(io.kind());
    }
    if let mysql::Error::DriverError(DriverError::CouldNotConnect(Some((_, _, kind)))) = my {
        return Some(*kind);
    }
    matches!(
        my,
        mysql::Error::DriverError(DriverError::ConnectTimeout | DriverError::Timeout)
    )
    .then_some(std::io::ErrorKind::TimedOut)
}

/// Classify a MySQL error by numeric code (<https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html>), else by the state of its connection.
fn classify_mysql_error(err: &mysql::Error) -> Option<RetryClass> {
    if let mysql::Error::MySqlError(said) = err {
        return match said.code {
            // ER_LOCK_DEADLOCK
            1213 => Some(transient(false, 1_000)),
            // ER_LOCK_WAIT_TIMEOUT
            1205 => Some(TRANSIENT_SAME_CONN),
            // ER_CON_COUNT_ERROR, ER_SERVER_SHUTDOWN
            1040 | 1053 => Some(transient(true, 15_000)),
            // ER_NET_READ_ERROR .. ER_NET_WRITE_INTERRUPTED, ER_CLIENT_INTERACTION_TIMEOUT
            1158..=1161 | 4031 => Some(TRANSIENT_RECONNECT),
            _ => final_number(),
        };
    }
    if let mysql::Error::CodecError(codec) = err {
        return classify_wire_io(codec);
    }
    if matches!(err, mysql::Error::IoError(_)) {
        return Some(TRANSIENT_RECONNECT);
    }
    socket_kind(err).map(|kind| classify_io_kind(kind).unwrap_or(TRANSIENT_RECONNECT))
}

/// The cause a MySQL or MariaDB error number names (<https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html>).
fn mysql_group(err: &mysql::Error) -> Option<FailureGroup> {
    let mysql::Error::MySqlError(said) = err else {
        return None;
    };
    FailureGroup::filed(
        &said.code,
        &[
            (&[1213], FailureGroup::Deadlock),
            (&[1205, 3572], FailureGroup::LockTimeout),
            (&[3024, 1969], FailureGroup::StatementTimeout),
            (&[1142, 1143, 1227, 1370], FailureGroup::Privilege),
            (&[1044, 1045, 1698], FailureGroup::SourceAuth),
            (&[1021, 1114], FailureGroup::DiskFull),
            (&[1037, 1038, 1041], FailureGroup::OutOfMemory),
        ],
    )
}

/// The object a MySQL error names as absent: a relation by ER_NO_SUCH_TABLE, a database by ER_BAD_DB_ERROR.
fn mysql_absent(err: &mysql::Error) -> Option<AbsentObject> {
    let mysql::Error::MySqlError(said) = err else {
        return None;
    };
    match said.code {
        1146 => Some(AbsentObject::Relation),
        code => (code == 1049).then_some(AbsentObject::Database),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::retry::{
        PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_error, transient,
    };
    use crate::error::{AbsentObject, absent_object, codes};
    use crate::mysql::errors::{MYSQL, classify_mysql_error};

    /// The server's number for a missing table or database is told by number, and its neighbours are not; a stop over it keeps the object.
    #[test]
    fn a_number_names_the_absent_object_and_a_stop_keeps_it() {
        let (relation, database) = (Some(AbsentObject::Relation), Some(AbsentObject::Database));
        for (code, want) in [
            (1146, relation),
            (1049, database),
            (1054, None),
            (1051, None),
        ] {
            let said = mysql::error::MySqlError {
                state: "42S02".into(),
                message: "said".into(),
                code,
            };
            let met = anyhow::Error::uncoded_of(&MYSQL, mysql::Error::MySqlError(said));
            assert_eq!(absent_object(&met), want, "{code}");
            let flat = crate::error::coded_flat(codes::RUN_UNITS_FAILED, met);
            assert_eq!(absent_object(&flat), want, "{code}");
        }
    }

    /// A MySQL connect that found no server is classed by the socket's kind the driver kept.
    #[test]
    fn a_mysql_dial_failure_is_classed_by_the_kind_the_driver_kept() {
        use mysql::error::DriverError as D;
        use std::io::ErrorKind as K;
        let class = |e| {
            classify_error(&anyhow::Error::uncoded_of(
                &MYSQL,
                mysql::Error::DriverError(e),
            ))
        };
        let dial = |kind| D::CouldNotConnect(Some(("db:3306".into(), "x".into(), kind)));
        for kind in [K::ConnectionRefused, K::TimedOut, K::Other] {
            assert_eq!(class(dial(kind)), TRANSIENT_RECONNECT, "{kind:?}");
        }
        assert_eq!(class(D::ConnectTimeout), TRANSIENT_RECONNECT);
        assert_eq!(class(D::Timeout), TRANSIENT_RECONNECT);
        for refused in [
            dial(K::InvalidInput),
            D::CouldNotConnect(None),
            D::TlsNotSupported,
            D::PacketOutOfSync,
        ] {
            assert_eq!(class(refused), PERMANENT);
        }
    }

    /// MySQL ER_QUERY_TIMEOUT (3024) is permanent by its code, whatever its message says.
    #[test]
    fn test_mysql_query_timeout_code_3024_is_permanent() {
        let err = mysql::Error::MySqlError(mysql::error::MySqlError {
            state: "HY000".to_string(),
            message: "Query interrupted: timed out".to_string(),
            code: 3024,
        });
        let c = classify_error(&anyhow::Error::uncoded_of(&MYSQL, err));
        assert_eq!(
            c, PERMANENT,
            "MySQL ER_QUERY_TIMEOUT (3024) is a deterministic duration timeout — must be permanent regardless of message wording"
        );
    }

    /// Each MySQL server code maps to its class by code, whatever the message says.
    #[test]
    fn each_mysql_code_maps_to_its_class() {
        let class = |code: u16| {
            classify_mysql_error(&mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "HY000".to_string(),
                message: "x".to_string(),
                code,
            }))
        };
        assert_eq!(class(1213), Some(transient(false, 1_000)));
        assert_eq!(class(1205), Some(TRANSIENT_SAME_CONN));
        for code in [1040, 1053] {
            assert_eq!(class(code), Some(transient(true, 15_000)), "{code}");
        }
        for code in [
            1045, 1044, 1049, 1146, 1064, 3024, 1051, 1052, 1054, 1142, 1143,
        ] {
            assert_eq!(class(code), Some(PERMANENT), "{code}");
        }
        for code in [1158, 1159, 1160, 1161, 4031] {
            assert_eq!(class(code), Some(TRANSIENT_RECONNECT), "{code}");
        }
        for code in [1157, 1162, 9999] {
            assert_eq!(class(code), Some(PERMANENT), "{code}");
        }
    }

    /// A permanent MySQL number exits 1 whatever transient word the object it quotes holds.
    #[test]
    fn a_permanent_mysql_number_exits_1_whatever_the_name_it_quotes_holds() {
        for (code, message) in [
            (1054, "Unknown column 'login_timeout' in 'field list'"),
            (1054, "Unknown column 'dns_cache' in 'field list'"),
            (1051, "Unknown table 'login_timeouts'"),
            (1052, "Column 'deadlock_flag' in field list is ambiguous"),
            (
                1142,
                "SELECT command denied to user 'dns_user'@'h' for table 'login_timeouts'",
            ),
            (
                1143,
                "SELECT command denied to user 'u'@'h' for column 'deadlock_flag' in table 't'",
            ),
        ] {
            let inner = anyhow::Error::uncoded_of(
                &MYSQL,
                mysql::Error::MySqlError(mysql::error::MySqlError {
                    state: "42S22".to_string(),
                    message: message.to_string(),
                    code,
                }),
            );
            let out = crate::error::recoded(
                &inner,
                crate::error::codes::SOURCE_QUERY_FAILED,
                "export 'o': the read stopped",
            );
            assert_eq!(
                crate::error::classify_exit(&out),
                1,
                "mysql {code}: {out:#}"
            );
        }
    }

    /// A MySQL number rivet does not type is decided exactly as before.
    #[test]
    fn a_mysql_number_that_is_not_typed_is_decided_as_before() {
        for (code, message, exit) in [
            (1062, "Duplicate entry 'a' for key 'k'", 1),
            (1062, "Duplicate entry 'dns_cache' for key 'k'", 1),
            (1213, "Deadlock found when trying to get lock", 2),
            (1053, "Server shutdown in progress", 2),
        ] {
            let inner = anyhow::Error::uncoded_of(
                &MYSQL,
                mysql::Error::MySqlError(mysql::error::MySqlError {
                    state: "HY000".to_string(),
                    message: message.to_string(),
                    code,
                }),
            );
            let out = crate::error::recoded(
                &inner,
                crate::error::codes::SOURCE_QUERY_FAILED,
                "export 'o': the read stopped",
            );
            assert_eq!(
                crate::error::classify_exit(&out),
                exit,
                "mysql {code}: {message}"
            );
        }
    }

    /// A connection lost while a packet is half read is retried; every other codec error keeps its class.
    #[test]
    fn mysql_codec_errors_keep_their_class_except_a_connection_lost_mid_packet() {
        use mysql_common::proto::codec::error::PacketCodecError;
        use std::io::{Error as E, ErrorKind as K};
        let full = |e: mysql::Error| classify_error(&anyhow::Error::uncoded_of(&MYSQL, e));
        let codec = mysql::Error::CodecError;
        let cut = E::other("bytes remaining on stream");
        assert_eq!(full(codec(PacketCodecError::Io(cut))), TRANSIENT_RECONNECT);
        assert_eq!(
            full(codec(PacketCodecError::Io(E::from(K::ConnectionReset)))),
            TRANSIENT_RECONNECT
        );
        for kept in [
            codec(PacketCodecError::Io(E::from(K::InvalidData))),
            codec(PacketCodecError::PacketTooLarge),
            codec(PacketCodecError::PacketsOutOfSync),
            codec(PacketCodecError::BadCompressedPacketHeader),
        ] {
            assert_eq!(full(kept), PERMANENT);
        }
        for io in [K::ConnectionReset, K::InvalidData] {
            assert_eq!(
                full(mysql::Error::IoError(E::from(io))),
                TRANSIENT_RECONNECT
            );
        }
    }

    /// The history files a failure under the cause its number names, and a neighbour of it under none.
    #[test]
    fn a_number_names_the_group_of_a_failure() {
        use crate::error::FailureGroup as G;
        for (code, want) in [
            (1213, Some(G::Deadlock)),
            (1205, Some(G::LockTimeout)),
            (3572, Some(G::LockTimeout)),
            (3024, Some(G::StatementTimeout)),
            (1969, Some(G::StatementTimeout)),
            (1142, Some(G::Privilege)),
            (1143, Some(G::Privilege)),
            (1227, Some(G::Privilege)),
            (1370, Some(G::Privilege)),
            (1044, Some(G::SourceAuth)),
            (1045, Some(G::SourceAuth)),
            (1698, Some(G::SourceAuth)),
            (1021, Some(G::DiskFull)),
            (1114, Some(G::DiskFull)),
            (1037, Some(G::OutOfMemory)),
            (1038, Some(G::OutOfMemory)),
            (1041, Some(G::OutOfMemory)),
            (1146, Some(G::RelationNotFound)),
            (1049, Some(G::DatabaseNotFound)),
            (1053, Some(G::Connection)),
            (1054, None),
            (1317, None),
        ] {
            let said = mysql::error::MySqlError {
                state: "HY000".into(),
                message: "deadlock, timeout, denied".into(),
                code,
            };
            let met = anyhow::Error::uncoded_of(&MYSQL, mysql::Error::MySqlError(said));
            assert_eq!(crate::error::failure_group(&met), want, "{code}");
        }
    }
}
