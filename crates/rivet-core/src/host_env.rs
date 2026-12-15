//! The seam every new product env read goes through; unit tests overlay values here instead of mutating the process environment.

use std::env::VarError;

#[cfg(any(test, feature = "testkit"))]
use std::{collections::BTreeMap, sync::Mutex};

#[cfg(any(test, feature = "testkit"))]
static OVERLAY: Mutex<BTreeMap<String, Option<String>>> = Mutex::new(BTreeMap::new());

/// The value of `name` in the process environment, or the test overlay's value for it.
pub fn var(name: &str) -> Result<String, VarError> {
    #[cfg(any(test, feature = "testkit"))]
    if let Some(shown) = OVERLAY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(name)
    {
        return shown.clone().ok_or(VarError::NotPresent);
    }
    std::env::var(name)
}

/// Make `name` read as `value` for the rest of this test binary.
#[cfg(any(test, feature = "testkit"))]
pub fn set(name: impl AsRef<str>, value: impl AsRef<str>) {
    OVERLAY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.as_ref().to_string(), Some(value.as_ref().to_string()));
}

/// Make `name` read as unset for the rest of this test binary.
#[cfg(any(test, feature = "testkit"))]
pub fn remove(name: impl AsRef<str>) {
    OVERLAY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.as_ref().to_string(), None);
}
