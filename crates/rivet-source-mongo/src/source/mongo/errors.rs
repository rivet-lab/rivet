//! What a MongoDB driver error means: its retry class and the socket error it keeps.

use crate::error::codes;
use crate::error::retry::{PERMANENT, RetryClass, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN};
use crate::error::{Code, Driver, FailureGroup, Result};

/// The reader of the errors of the `mongodb` driver.
pub(crate) static MONGO: Driver = Driver {
    retry: |e| e.downcast_ref().and_then(classify_mongo_error),
    socket: |e| {
        let e: &mongodb::error::Error = e.downcast_ref()?;
        if let mongodb::error::ErrorKind::Io(io) = &*e.kind {
            return Some(io.kind());
        }
        None
    },
    absent: |_| None,
    refuses_value: |_| false,
    group: |e| e.downcast_ref().and_then(mongo_group),
};

/// Lift the driver's error into a coded anyhow one that keeps what it means.
pub(crate) trait Mongo<T> {
    /// The value, or the driver's error as a failed query.
    fn mongo(self) -> Result<T>;

    /// The value, or the statement timeout's error when the server cut a read limited to `limit_s` seconds.
    fn within(self, limit_s: u64) -> Result<T>;

    /// The value, or the driver's error under `code`.
    fn mongo_as(self, code: &'static Code) -> Result<T>;
}

impl<T> Mongo<T> for std::result::Result<T, mongodb::error::Error> {
    fn mongo(self) -> Result<T> {
        self.mongo_as(&codes::SOURCE_QUERY_FAILED)
    }

    fn within(self, limit_s: u64) -> Result<T> {
        const MAX_TIME_MS_EXPIRED: i32 = 50;
        match self {
            Err(e) if limit_s > 0 && command_code(&e) == Some(MAX_TIME_MS_EXPIRED) => {
                Err(statement_timed_out(limit_s).into())
            }
            other => other.mongo(),
        }
    }

    fn mongo_as(self, code: &'static Code) -> Result<T> {
        self.map_err(|e| anyhow::Error::met(code, &MONGO, e))
    }
}

/// The cause a MongoDB error names: a refused login, or the command code (<https://www.mongodb.com/docs/manual/reference/error-codes/>).
fn mongo_group(err: &mongodb::error::Error) -> Option<FailureGroup> {
    use mongodb::error::ErrorKind;
    let kind = &*err.kind;
    if matches!(kind, ErrorKind::Authentication { .. }) {
        return Some(FailureGroup::SourceAuth);
    }
    FailureGroup::filed(
        &command_code(err)?,
        &[
            (&[13], FailureGroup::Privilege),
            (&[18], FailureGroup::SourceAuth),
            (&[24], FailureGroup::LockTimeout),
            (&[26], FailureGroup::RelationNotFound),
            (&[50, 262], FailureGroup::StatementTimeout),
            (&[146], FailureGroup::OutOfMemory),
            (&[14031], FailureGroup::DiskFull),
        ],
    )
}

/// The stop of a read the server cut by `maxTimeMS`, which `tuning.statement_timeout_s` set to `seconds`.
fn statement_timed_out(seconds: u64) -> crate::error::StatementDurationTimeout {
    crate::error::StatementDurationTimeout::new(format!(
        "mongodb: statement timeout after {seconds}s (tuning.statement_timeout_s) — \
         the server worked on this read longer than that; read the collection in pages \
         with `source.mongo.page_size` (each page is a read of its own) or raise \
         `tuning.statement_timeout_s`"
    ))
}

/// The number of the command error `e` is, if it is one.
fn command_code(e: &mongodb::error::Error) -> Option<i32> {
    let mongodb::error::ErrorKind::Command(refused) = &*e.kind else {
        return None;
    };
    Some(refused.code)
}

/// Classify a MongoDB driver error by its kind and the retryable-read command codes of the MongoDB spec.
fn classify_mongo_error(err: &mongodb::error::Error) -> Option<RetryClass> {
    use mongodb::error::ErrorKind;
    const RETRYABLE_READ_CODES: &[i32] = &[
        6,     // HostUnreachable
        7,     // HostNotFound
        89,    // NetworkTimeout
        91,    // ShutdownInProgress
        134,   // ReadConcernMajorityNotAvailableYet
        189,   // PrimarySteppedDown
        262,   // ExceededTimeLimit
        9001,  // SocketException
        10107, // NotWritablePrimary
        11600, // InterruptedAtShutdown
        11602, // InterruptedDueToReplStateChange
        13435, // NotPrimaryNoSecondaryOk
        13436, // NotPrimaryOrSecondary
    ];
    let kind = &*err.kind;
    if matches!(
        kind,
        ErrorKind::Io(_)
            | ErrorKind::DnsResolve { .. }
            | ErrorKind::ServerSelection { .. }
            | ErrorKind::ConnectionPoolCleared { .. }
    ) {
        return Some(TRANSIENT_RECONNECT);
    }
    if matches!(kind, ErrorKind::InvalidResponse { .. }) {
        return seeded!(
            "connection-cut-mid-row-not-retried",
            None,
            Some(TRANSIENT_RECONNECT)
        );
    }
    if let ErrorKind::Command(refused) = kind {
        const LOCK_TIMEOUT: i32 = 24;
        return match RETRYABLE_READ_CODES.contains(&refused.code) {
            true => Some(TRANSIENT_RECONNECT),
            false => (refused.code == LOCK_TIMEOUT).then_some(TRANSIENT_SAME_CONN),
        };
    }
    matches!(kind, ErrorKind::Authentication { .. }).then_some(PERMANENT)
}

#[cfg(test)]
mod tests {
    use crate::error::retry::{
        PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_error,
    };
    use crate::source::mongo::errors::{MONGO, Mongo};

    /// A MongoDB lock wait that timed out keeps the connection; another command number is final.
    #[test]
    fn a_mongo_lock_timeout_waits_on_the_same_connection() {
        let met = |code: i32| {
            let refused = serde_json::from_value(serde_json::json!({ "code": code }));
            let refused = mongodb::error::ErrorKind::Command(refused.expect("a command error"));
            classify_error(&anyhow::Error::uncoded_of(
                &MONGO,
                mongodb::error::Error::from(refused),
            ))
        };
        assert_eq!(met(24), TRANSIENT_SAME_CONN);
        assert_eq!(met(26), PERMANENT);
    }

    /// The error the driver builds from a reply cut inside its document is retried on a fresh connection; a document that does not decode is not.
    #[test]
    fn a_mongo_reply_cut_inside_its_document_is_retried_and_an_undecodable_one_is_not() {
        use mongodb::bson::{RawDocument, doc, from_document};
        let whole = mongodb::bson::to_vec(&doc! { "ok": 1.0 }).unwrap();
        let cut = RawDocument::from_bytes(&whole[..whole.len() - 2]).unwrap_err();
        let cut = mongodb::error::Error::from(cut);
        assert_eq!(
            classify_error(&anyhow::Error::uncoded_of(&MONGO, cut)),
            TRANSIENT_RECONNECT
        );
        let undecodable = from_document::<Vec<i32>>(doc! { "a": 1 }).unwrap_err();
        let undecodable = mongodb::error::Error::from(undecodable);
        assert_eq!(
            classify_error(&anyhow::Error::uncoded_of(&MONGO, undecodable)),
            PERMANENT
        );
    }

    /// The history files a failure under the cause its command code names, and another code under none.
    #[test]
    fn a_number_names_the_group_of_a_failure() {
        use crate::error::FailureGroup as G;
        for (code, want) in [
            (13, Some(G::Privilege)),
            (18, Some(G::SourceAuth)),
            (24, Some(G::LockTimeout)),
            (26, Some(G::RelationNotFound)),
            (50, Some(G::StatementTimeout)),
            (262, Some(G::StatementTimeout)),
            (146, Some(G::OutOfMemory)),
            (14031, Some(G::DiskFull)),
            (91, Some(G::Connection)),
            (2, None),
        ] {
            let refused = serde_json::from_value(serde_json::json!({ "code": code }));
            let refused = mongodb::error::ErrorKind::Command(refused.expect("a command error"));
            let met = anyhow::Error::uncoded_of(&MONGO, mongodb::error::Error::from(refused));
            assert_eq!(crate::error::failure_group(&met), want, "{code}");
        }
    }

    /// Only the server's stop of a read rivet limited is told as the statement timeout.
    #[test]
    fn only_a_limited_read_cut_by_the_server_is_a_statement_timeout() {
        for (code, limit_s, told) in [(50, 7, true), (50, 0, false), (26, 7, false)] {
            let refused = serde_json::from_value(serde_json::json!({ "code": code }));
            let refused = mongodb::error::ErrorKind::Command(refused.expect("a command error"));
            let met: Result<(), _> = Err(mongodb::error::Error::from(refused));
            let stop = met.within(limit_s).expect_err("a failed read");
            let timeout = stop.downcast_ref::<crate::error::StatementDurationTimeout>();
            assert_eq!(timeout.is_some(), told, "{code} under {limit_s}: {stop:#}");
        }
    }
}
