//! A server's error for the tests of a crate that knows no database driver.

use crate::error::retry::RetryClass;
use crate::error::{AbsentObject, Driver};

/// A database server's own error, as a driver hands it on.
#[derive(Debug)]
struct ServerSaid {
    absent: Option<AbsentObject>,
    retry: RetryClass,
    words: String,
}

impl std::fmt::Display for ServerSaid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.words)
    }
}

impl std::error::Error for ServerSaid {}

/// The reader of a [`ServerSaid`].
static SERVER: Driver = Driver {
    retry: |e| Some(e.downcast_ref::<ServerSaid>()?.retry),
    absent: |e| e.downcast_ref::<ServerSaid>()?.absent,
    ..anyhow::NO_DRIVER
};

/// An error a server answered with `words`, which names `absent` as an object it does not hold and may be retried as `retry` says.
pub fn server_said(absent: Option<AbsentObject>, retry: RetryClass, words: &str) -> anyhow::Error {
    let said = ServerSaid {
        absent,
        retry,
        words: words.to_string(),
    };
    anyhow::Error::uncoded_of(&SERVER, said)
}

#[cfg(test)]
mod tests {
    use crate::error::AbsentObject;
    use crate::error::retry::{RetryClass, classify_error, transient};
    use crate::error::server_said::server_said;

    /// The words, the missing object and the retry advice given to a server's error are read back from it.
    #[test]
    fn what_a_server_said_is_read_back_from_the_error() {
        let e = server_said(
            Some(AbsentObject::Relation),
            transient(true, 250),
            "no such table",
        )
        .context("reading");
        assert_eq!(format!("{e:#}"), "reading: no such table");
        assert_eq!(
            crate::error::absent_object(&e),
            Some(AbsentObject::Relation)
        );
        let class = classify_error(&e);
        assert!(class.is_transient() && class.needs_reconnect());
        assert_eq!(class.extra_delay_ms(), 250);
        assert_eq!(RetryClass::Permanent.extra_delay_ms(), 0);
    }
}
