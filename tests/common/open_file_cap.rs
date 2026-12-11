//! A command run under a lowered open-file limit, set by the shell the child execs from.

use std::process::Command;

/// `cmd` re-run as `sh -c 'ulimit -n N && exec ...'`: the limit binds the child alone, and the `exec` keeps its pid.
pub fn with_open_file_cap(cmd: &Command, most: u64) -> Command {
    let mut capped = Command::new("/bin/sh");
    capped
        .args(["-c", r#"ulimit -n "$0" && exec "$@""#])
        .arg(most.to_string())
        .arg(cmd.get_program())
        .args(cmd.get_args());
    if let Some(dir) = cmd.get_current_dir() {
        capped.current_dir(dir);
    }
    for (key, value) in cmd.get_envs() {
        match value {
            Some(value) => capped.env(key, value),
            None => capped.env_remove(key),
        };
    }
    capped
}
