//! A cross-process exclusive advisory lock on a temp file, released by an explicit unlock.

use std::fs::{File, OpenOptions};

/// An exclusive `flock(2)` on a file, unlocked before the close because a child forked while it was held keeps a copy of the descriptor.
pub struct HeldLock {
    file: File,
}

impl HeldLock {
    /// Block until `<temp dir>/<file_name>` is free and hold it.
    pub fn take(file_name: &str) -> Self {
        let path = std::env::temp_dir().join(file_name);
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .unwrap_or_else(|e| panic!("open lock {}: {e}", path.display()));
        file.lock()
            .unwrap_or_else(|e| panic!("flock(LOCK_EX) on {} failed: {e}", path.display()));
        Self { file }
    }

    /// A second descriptor on the held file, as a process spawned while the lock is held would carry.
    #[allow(dead_code)]
    pub fn descriptor_copy(&self) -> std::io::Result<File> {
        self.file.try_clone()
    }
}

impl Drop for HeldLock {
    /// Unlock the descriptor itself, then let the close follow.
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}
