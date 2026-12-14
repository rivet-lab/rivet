//! The source tree read once per test process: one walk per root and one read per file, shared by the whole-tree guards.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// Every file under `rel` (repo-relative) whose extension is `ext`, sorted by path, walked once per process.
pub fn files(rel: &str, ext: &str) -> &'static [PathBuf] {
    type Walks = HashMap<(String, String), &'static [PathBuf]>;
    static WALKS: OnceLock<Mutex<Walks>> = OnceLock::new();
    let mut walks = WALKS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    walks
        .entry((rel.to_string(), ext.to_string()))
        .or_insert_with(|| {
            let mut out = Vec::new();
            let mut stack = vec![super::nonvacuity::repo_root().join(rel)];
            while let Some(dir) = stack.pop() {
                for p in std::fs::read_dir(&dir)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|e| e.path())
                {
                    if p.is_dir() {
                        stack.push(p);
                    } else if p.extension().is_some_and(|x| x == ext) {
                        out.push(p);
                    }
                }
            }
            out.sort();
            Box::leak(out.into_boxed_slice())
        })
}

/// The text of the file at `path`, read once per process; `None` when it cannot be read as UTF-8.
pub fn text(path: &Path) -> Option<&'static str> {
    static TEXTS: OnceLock<Mutex<HashMap<PathBuf, Option<&'static str>>>> = OnceLock::new();
    let mut texts = TEXTS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *texts.entry(path.to_path_buf()).or_insert_with(|| {
        std::fs::read_to_string(path)
            .ok()
            .map(|t| &*Box::leak(t.into_boxed_str()))
    })
}
