//! The public surface of rivet-source-pg: every item named outside the crate, by module path.

pub mod connect {
    pub mod postgres {
        pub use crate::connect::postgres::connect_client;
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::connect::postgres::wire_recorder;
    }
}

pub mod source {
    pub mod postgres {
        pub use crate::source::postgres::{
            PostgresEngine, PostgresSource, connect_client, pg_in_recovery, type_mappings_on,
        };
        pub mod cdc {
            pub use crate::source::postgres::cdc::decode::parse_test_decoding;
            pub use crate::source::postgres::cdc::slot::{drop_slot, slot_exists};
            pub use crate::source::postgres::cdc::types::Domains;
        }
        pub mod server_stats {
            pub use crate::source::postgres::server_stats::{
                active_sessions, checkpoint_pressure, pgbouncer_pools, pgbouncer_stats,
                relation_locks, table_stats, top_queries_by_io,
            };
        }
        pub mod pgoutput {
            pub use crate::source::postgres::wire_types::read_any_bytes;
        }
        pub mod column_grants {
            pub use crate::source::postgres::column_grants::{
                readable_columns, readable_columns_of,
            };
        }
    }
}
