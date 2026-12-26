//! The public surface of rivet-load-snowflake: every item named outside the crate, by module path.

pub mod snowflake {
    pub use crate::snowflake::{
        Place, Snowflake, SnowflakeLoader, missing_snowflake_place, snowflake_login,
    };
}
