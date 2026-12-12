//! Lock helpers that keep a poisoned mutex usable.

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Locks `m`, taking the guard of a poisoned mutex: its holders only append or replace whole values.
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Consumes `m`, taking the value of a poisoned mutex.
pub(crate) fn into_inner<T>(m: Mutex<T>) -> T {
    m.into_inner().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mutex poisoned by a panicking holder still locks and unwraps to its value.
    #[test]
    fn a_poisoned_mutex_still_locks_and_unwraps() {
        let m = Mutex::new(vec![1]);
        let poisoned = std::thread::scope(|s| {
            s.spawn(|| {
                let mut g = m.lock().unwrap_or_else(PoisonError::into_inner);
                g.push(2);
                panic!("poison the mutex");
            })
            .join()
            .is_err()
        });
        assert!(poisoned && m.is_poisoned());
        lock(&m).push(3);
        assert_eq!(into_inner(m), vec![1, 2, 3]);
    }
}
