//! The one minter of a test object name in the stand registry's object-name grammar (`dev/stand/registry.yaml`: `object_name`).

use std::sync::atomic::{AtomicU64, Ordering};

static MINTED: AtomicU64 = AtomicU64::new(0);

/// A test object name owned by this process, `<prefix>_<pid>r<n>`: the `r` before the counter marks a name the grammar minted.
pub fn unique_name(prefix: &str) -> String {
    let n = MINTED.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}_{}r{n}", std::process::id())
}

#[cfg(test)]
mod tests {
    use crate::object_name::unique_name;

    /// Two names minted by one process differ only in the counter after the `r` mark.
    #[test]
    fn a_name_is_the_prefix_the_pid_and_a_marked_counter() {
        let pid = std::process::id();
        let (a, b) = (unique_name("t"), unique_name("t"));
        assert!(a.starts_with(&format!("t_{pid}r")), "{a}");
        assert_ne!(a, b);
    }
}
