//! The public surface of rivet-access: every item named outside the crate, by module path.

pub mod access {
    pub use crate::sessions::{Another, Expected, RunSessions, StreamSessions};
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::{sessions::no_sessions, testkit::TEST_ENGINES};
}
