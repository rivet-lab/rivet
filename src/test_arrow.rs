//! Arrow array construction for unit tests.

use arrow::array::{Array, ArrayRef};
use std::sync::Arc;

/// `array` as the shared trait-object column a record batch holds.
pub(crate) fn array_ref(array: impl Array + 'static) -> ArrayRef {
    Arc::new(array)
}
