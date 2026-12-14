//! Signals to a process this test spawned, through safe `rustix` wrappers.

use rustix::process::{Pid, Signal, kill_process, kill_process_group};

/// The typed pid of a child this test spawned; panics on the one raw value (zero) that names no process.
fn pid_of(raw: u32) -> Pid {
    Pid::from_raw(i32::try_from(raw).unwrap()).expect("a child pid is not zero")
}

/// Send `sig` to the live child `pid`.
pub fn signal_pid(pid: u32, sig: Signal) -> std::io::Result<()> {
    kill_process(pid_of(pid), sig).map_err(std::io::Error::from)
}

/// Send `sig` to the process group the child `pid` leads.
pub fn signal_group(pid: u32, sig: Signal) -> std::io::Result<()> {
    kill_process_group(pid_of(pid), sig).map_err(std::io::Error::from)
}
