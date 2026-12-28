//! A child run under a wall clock of its own.

use std::path::Path;
use std::process::Command;

/// A preloaded `clock_gettime` that puts the wall clock `RIG_CLOCK_BACK_S` seconds behind the host's.
const CLOCK_SHIM: &str = r#"
#define _GNU_SOURCE
#include <stdlib.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
int clock_gettime(clockid_t id, struct timespec *t) {
    int r = (int)syscall(SYS_clock_gettime, id, t);
    const char *back = getenv("RIG_CLOCK_BACK_S");
    if (r == 0 && id == CLOCK_REALTIME && back) t->tv_sec -= atol(back);
    return r;
}
"#;

/// The compiled [`CLOCK_SHIM`], built once per test process.
fn clock_shim() -> &'static Path {
    static BUILT: std::sync::OnceLock<(tempfile::TempDir, std::path::PathBuf)> =
        std::sync::OnceLock::new();
    let (_, library) = BUILT.get_or_init(|| {
        let dir = tempfile::tempdir().expect("a directory for the clock shim");
        let (source, library) = (dir.path().join("clock.c"), dir.path().join("clock.so"));
        std::fs::write(&source, CLOCK_SHIM).expect("write the clock shim");
        let built = Command::new("cc")
            .args(["-shared", "-fPIC", "-o"])
            .args([&library, &source])
            .status()
            .expect("run cc");
        assert!(built.success(), "cc did not build the clock shim: {built}");
        (dir, library)
    });
    library
}

/// Put the wall clock `cmd` reads `seconds` behind the host's.
pub(super) fn set_clock_back(cmd: &mut Command, seconds: u64) {
    cmd.env("LD_PRELOAD", clock_shim())
        .env("RIG_CLOCK_BACK_S", seconds.to_string());
}
