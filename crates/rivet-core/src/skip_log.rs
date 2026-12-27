//! The one live-test skip recorder, mounted by `tests/common/skip.rs` and used by the lib's unit tests.

/// Record a live-test skip: print `RIVET-SKIP <test> — <why>` and append it to the skip log the gate grades.
pub fn skip_live(why: &str) {
    let who = std::thread::current()
        .name()
        .unwrap_or("<unnamed test>")
        .to_string();
    let line = format!("RIVET-SKIP {who} — {why}");
    eprintln!("{line}");
    let path = crate::host_env::EnvVar::SkipLog.var().unwrap_or_else(|_| {
        format!(
            "{}/rivet-skips.log",
            crate::host_env::EnvVar::CargoTargetDir
                .var()
                .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/../../target").into())
        )
    });
    if let Some(dir) = std::path::Path::new(&path).parent() {
        crate::error::best_effort(
            "making the skip log directory",
            std::fs::create_dir_all(dir),
        );
    }
    use std::io::Write as _;
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        crate::error::best_effort(
            "writing the skip log",
            f.write_all(format!("{line}\n").as_bytes()),
        );
    }
}
