//! The public surface of rivet-source-mysql: every item named outside the crate, by module path.

pub mod mysql {
    pub use crate::mysql::{
        MysqlEngine, MysqlProxyKind, MysqlSource, connect_pool, type_mappings_on, zero_date_counts,
        zero_date_warning,
    };
    pub mod cdc {
        pub use crate::mysql::cdc::MysqlChangeStream;
    }
    #[cfg(any(test, feature = "testkit"))]
    pub mod fake_server {
        pub use crate::mysql::fake_server::answering_counts;
    }
}
