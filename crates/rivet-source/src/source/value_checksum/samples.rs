//! Shared checksum sample schema for the offline tests.

use arrow::datatypes::{DataType, SchemaRef};

/// Three nullable Int64 columns `a`, `b`, `c`.
pub fn schema3() -> SchemaRef {
    std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("a", DataType::Int64, true),
        arrow::datatypes::Field::new("b", DataType::Int64, true),
        arrow::datatypes::Field::new("c", DataType::Int64, true),
    ]))
}
