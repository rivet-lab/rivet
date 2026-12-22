//! The public surface of rivet-source-pg: every item named outside the crate, by module path.

pub mod connect {
    pub mod postgres {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::connect::postgres::wire_recorder;
        pub use crate::connect::postgres::{connect_client, read_pinned};
    }
}

pub mod source {
    pub mod postgres {
        pub use crate::source::postgres::{
            PostgresEngine, PostgresSource, connect_client, type_mappings_on,
        };
        pub mod cdc {
            pub use crate::source::postgres::cdc::{
                Domains, drop_slot, parse_test_decoding, pg_slot_missing_refusal, slot_exists,
            };
        }
        pub mod column_grants {
            pub use crate::source::postgres::column_grants::{
                readable_columns, readable_columns_of,
            };
        }
        pub mod slot_retention {
            pub use crate::source::postgres::slot_retention::{
                PG_RETAINED_WAL_FAIL_BYTES, mib, pg_foreign_slots_warning, pg_retained_wal_warning,
            };
        }
    }
}
