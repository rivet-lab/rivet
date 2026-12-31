//! The Iceberg target: a format v3 table made of the exported Parquet files.

mod avro;
mod commit;
pub(crate) mod loader;
mod merge;
mod metadata;
mod schema;
mod table;
mod vector;
pub(crate) mod warehouse;
