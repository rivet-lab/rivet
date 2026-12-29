//! The public surface of rivet-source-oracle: every item named outside the crate, by module path.

pub mod source {
    pub mod oracle {
        pub use crate::source::oracle::{
            OracleEngine, declared_wider_columns, is_sub_microsecond_type,
        };
        pub mod cdc {
            pub use crate::source::oracle::cdc::cell::read_any_text;
            pub use crate::source::oracle::cdc::tables::{
                CatalogColumn, MAJOR_VERSION_SQL, catalog_column, catalog_columns_sql,
                refuse_uncapturable_tables, refuse_unmineable, unmineable,
            };
        }
        pub mod column_grants {
            pub use crate::source::oracle::column_grants::readable_relation;
        }
    }
}
