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
