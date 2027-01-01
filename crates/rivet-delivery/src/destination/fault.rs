//! What a failed request to a destination says about the operator's setup, by the types of its error.

use crate::error::retry::{classify_io_kind, opendal_error};
use crate::error::{codes, error_code};

/// Why a destination refused or did not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFault {
    /// The Azure SAS token is past its expiry.
    SasExpired,
    /// The credential is missing, unusable or refused, or it lacks a right.
    Denied,
    /// The machine's own file system refused the write.
    NotPermitted,
    /// The bucket, the container or the directory is not there.
    Absent,
    /// No answer came from the store.
    Unreachable,
    /// None of the above.
    Other,
}

/// The stop of an Azure SAS token that is past its expiry.
#[derive(Debug)]
pub(crate) struct SasExpired(pub(crate) chrono::DateTime<chrono::Utc>);

impl std::fmt::Display for SasExpired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Azure SAS token already expired (se={}). Generate a new SAS and re-export.",
            self.0.to_rfc3339()
        )
    }
}

impl std::error::Error for SasExpired {}

impl crate::error::Coded for SasExpired {
    fn code(&self) -> crate::error::Code {
        codes::DEST_CREDENTIALS_INVALID
    }
}

/// The fault of `err`, a failed request to a destination or a failed opening of one.
pub fn fault_of(err: &anyhow::Error) -> StoreFault {
    if err.downcast_ref::<SasExpired>().is_some() {
        return StoreFault::SasExpired;
    }
    let code = error_code(err);
    if code == Some(codes::DEST_CONTAINER_NOT_FOUND.id) {
        return StoreFault::Absent;
    }
    if code == Some(codes::DEST_CREDENTIALS_INVALID.id)
        || code == Some(codes::CONFIG_SECRET_UNSET.id)
    {
        return StoreFault::Denied;
    }
    err.chain()
        .find_map(fault_of_link)
        .unwrap_or(StoreFault::Other)
}

/// Whether `err` says the object a read asked for is not at the destination.
pub fn object_is_absent(err: &anyhow::Error) -> bool {
    err.chain().any(|e| match opendal_error(e) {
        Some(store) => store.kind() == opendal::ErrorKind::NotFound,
        None => e
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound),
    })
}

/// The fault one link of an error chain proves by its type.
fn fault_of_link(e: &(dyn std::error::Error + 'static)) -> Option<StoreFault> {
    if let Some(store) = opendal_error(e) {
        return fault_of_answer(store);
    }
    if e.is::<reqsign::Error>() {
        return Some(StoreFault::Denied);
    }
    if e.is::<reqwest::Error>() {
        return Some(StoreFault::Unreachable);
    }
    let kind = e.downcast_ref::<std::io::Error>()?.kind();
    if kind == std::io::ErrorKind::PermissionDenied {
        return Some(StoreFault::NotPermitted);
    }
    classify_io_kind(kind)?
        .is_transient()
        .then_some(StoreFault::Unreachable)
}

/// The fault a store's own answer proves: the kind OpenDAL gave it, else its status and the store's error code.
fn fault_of_answer(e: &opendal::Error) -> Option<StoreFault> {
    use opendal::ErrorKind;
    if e.kind() == ErrorKind::PermissionDenied {
        return Some(StoreFault::Denied);
    }
    if e.kind() == ErrorKind::NotFound {
        return Some(StoreFault::Absent);
    }
    match (status_of(e), store_code(e)) {
        (Some(401), _) | (_, Some("ExpiredToken" | "InvalidToken" | "TokenRefreshRequired")) => {
            Some(StoreFault::Denied)
        }
        (Some(404), _) => Some(StoreFault::Absent),
        _ => None,
    }
}

/// The HTTP status of the answer `e` was made from, which OpenDAL keeps only in the text of its `response` context.
fn status_of(e: &opendal::Error) -> Option<u16> {
    let shown = e.to_string();
    let (_, answer) = shown.split_once("response: Parts { status: ")?;
    answer.get(..3)?.parse().ok()
}

/// The error code an S3 store answered, which OpenDAL keeps only in the text of its message.
fn store_code(e: &opendal::Error) -> Option<&str> {
    let (_, code) = e.message().split_once("S3Error { code: \"")?;
    Some(code.split_once('"')?.0)
}

#[cfg(test)]
mod tests {
    use crate::destination::fault::{SasExpired, StoreFault, fault_of, object_is_absent};
    use crate::error::{coded, codes};
    use opendal::ErrorKind;

    /// The error OpenDAL makes of an answer with this HTTP status and message.
    fn answered(kind: ErrorKind, status: u16, message: &'static str) -> anyhow::Error {
        anyhow::Error::uncoded(opendal::Error::new(kind, message).with_context(
            "response",
            format!("Parts {{ status: {status}, version: HTTP/1.1, headers: {{}} }}"),
        ))
    }

    /// A file system error of this kind, as the local destination meets it.
    fn io(kind: std::io::ErrorKind) -> anyhow::Error {
        anyhow::Error::uncoded(std::io::Error::from(kind))
    }

    #[test]
    fn a_fault_is_read_from_the_types_of_the_error() {
        use std::io::ErrorKind as Io;
        let expired = SasExpired(chrono::DateTime::UNIX_EPOCH);
        for (err, want) in [
            (expired.into(), StoreFault::SasExpired),
            (
                coded(codes::DEST_CREDENTIALS_INVALID, "x"),
                StoreFault::Denied,
            ),
            (coded(codes::CONFIG_SECRET_UNSET, "x"), StoreFault::Denied),
            (
                coded(codes::DEST_CONTAINER_NOT_FOUND, "x"),
                StoreFault::Absent,
            ),
            (
                answered(ErrorKind::PermissionDenied, 403, "x"),
                StoreFault::Denied,
            ),
            (answered(ErrorKind::NotFound, 404, "x"), StoreFault::Absent),
            (
                answered(ErrorKind::Unexpected, 401, "x"),
                StoreFault::Denied,
            ),
            (
                answered(ErrorKind::Unexpected, 404, "x"),
                StoreFault::Absent,
            ),
            (
                answered(
                    ErrorKind::Unexpected,
                    400,
                    "S3Error { code: \"ExpiredToken\", message: \"x\" }",
                ),
                StoreFault::Denied,
            ),
            (
                answered(
                    ErrorKind::Unexpected,
                    400,
                    "S3Error { code: \"InvalidArgument\", message: \"ExpiredToken\" }",
                ),
                StoreFault::Other,
            ),
            (answered(ErrorKind::Unexpected, 500, "x"), StoreFault::Other),
            (io(Io::PermissionDenied), StoreFault::NotPermitted),
            (io(Io::ConnectionRefused), StoreFault::Unreachable),
            (io(Io::TimedOut), StoreFault::Unreachable),
            (io(Io::AlreadyExists), StoreFault::Other),
        ] {
            assert_eq!(fault_of(&err), want, "{err:#}");
        }
    }

    /// Words that name a fault prove nothing without a type.
    #[test]
    fn words_alone_are_no_fault() {
        for said in [
            "403 Forbidden",
            "permission denied",
            "token credentials",
            "NoSuchBucket, status: 404",
            "connection refused",
            "Azure SAS token already expired",
        ] {
            let err = coded(codes::DEST_REQUEST_FAILED, said);
            assert_eq!(fault_of(&err), StoreFault::Other, "{said}");
            assert!(!object_is_absent(&err), "{said}");
        }
    }

    #[test]
    fn an_absent_object_is_known_by_the_kind_of_the_error() {
        assert!(object_is_absent(&answered(ErrorKind::NotFound, 404, "x")));
        assert!(object_is_absent(&io(std::io::ErrorKind::NotFound)));
        assert!(!object_is_absent(&answered(
            ErrorKind::Unexpected,
            500,
            "not found"
        )));
        assert!(!object_is_absent(&io(std::io::ErrorKind::PermissionDenied)));
    }

    #[test]
    fn an_expired_sas_keeps_its_text_and_its_code() {
        let err = anyhow::Error::from(SasExpired(chrono::DateTime::UNIX_EPOCH));
        assert_eq!(
            format!("{err:#}"),
            "Azure SAS token already expired (se=1970-01-01T00:00:00+00:00). Generate a new SAS and re-export."
        );
        crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
    }
}
