//! The public surface of rivet-source-mysql: every item named outside the crate, by module path.

pub mod mysql {
    pub use crate::mysql::added_columns::read_any_time;
    pub use crate::mysql::cdc::json_text::read_any_json;
    pub use crate::mysql::{
        MysqlEngine, MysqlProxyKind, MysqlSource, connect_pool, connect_session, type_mappings_on,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub mod fake_server {
        pub use crate::mysql::fake_server::answering_counts;
    }
}
