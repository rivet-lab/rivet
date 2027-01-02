//! The stand locks (ADR-0043 S3): who waits for whom, and what is refused instead of waiting for ever.

use crate::stand::readiness::{Down, publisher_of};
use crate::stand::stand;
use crate::stand_lock::{Locks, Refused, Scope};
use std::io::BufRead;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::Duration;

/// Long enough for a thread that does not wait to answer.
const SOON: Duration = Duration::from_millis(300);
/// Long enough for a thread that was let through to answer on a loaded machine.
const LATE: Duration = Duration::from_secs(20);

/// Locks of a process of its own on `dir`.
fn process(dir: &Path) -> Locks {
    Locks::in_dir(dir, true)
}

/// Take `wanted` on another thread, as another process would, and send its locks once it holds them.
fn elsewhere(dir: &Path, wanted: &'static [(&'static str, Scope)]) -> Receiver<Locks> {
    let (sent, got) = channel();
    let mut locks = process(dir);
    std::thread::spawn(move || {
        locks.take(wanted).unwrap();
        let _ = sent.send(locks);
    });
    got
}

/// A reader waits while a cell holds the server exclusive, and another server is not held.
#[test]
fn a_reader_waits_for_the_cell_that_changes_its_server_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut changer = process(dir.path());
    changer.take(&[("my", Scope::ServerGlobal)]).unwrap();
    let reader = elsewhere(dir.path(), &[("my", Scope::ObjectsOnly)]);
    let other = elsewhere(dir.path(), &[("pg", Scope::ObjectsOnly)]);
    assert!(other.recv_timeout(LATE).is_ok());
    assert!(matches!(
        reader.recv_timeout(SOON),
        Err(RecvTimeoutError::Timeout)
    ));
    drop(changer);
    assert!(reader.recv_timeout(LATE).is_ok());
}

/// A cell in turn waits for the other one in turn and never for a reader, and holds no server while it waits.
#[test]
fn a_cell_in_turn_waits_for_the_turn_and_holds_no_server_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let mut reader = process(dir.path());
    reader.take(&[("ora", Scope::ObjectsOnly)]).unwrap();
    let mut first = process(dir.path());
    first.take(&[("ora", Scope::InTurn)]).unwrap();
    let second = elsewhere(
        dir.path(),
        &[("click", Scope::ObjectsOnly), ("ora", Scope::InTurn)],
    );
    assert!(second.recv_timeout(SOON).is_err());
    let changer = elsewhere(dir.path(), &[("click", Scope::ServerGlobal)]);
    drop(changer.recv_timeout(LATE).unwrap());
    drop(first);
    assert!(second.recv_timeout(LATE).is_ok());
}

/// A cell that changes a server waits for the one that holds it in turn.
#[test]
fn a_changer_waits_for_the_cell_in_turn() {
    let dir = tempfile::tempdir().unwrap();
    let mut turn = process(dir.path());
    turn.take(&[("ms", Scope::InTurn)]).unwrap();
    let changer = elsewhere(dir.path(), &[("ms", Scope::ServerGlobal)]);
    assert!(changer.recv_timeout(SOON).is_err());
    drop(turn);
    assert!(changer.recv_timeout(LATE).is_ok());
}

/// Readers share a server; once an exclusive taker waits, a new reader waits behind it.
#[test]
fn a_waiting_exclusive_taker_goes_before_a_later_reader() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = process(dir.path());
    first.take(&[("my", Scope::ObjectsOnly)]).unwrap();
    let second = elsewhere(dir.path(), &[("my", Scope::ObjectsOnly)]);
    drop(second.recv_timeout(LATE).unwrap());
    let changer = elsewhere(dir.path(), &[("my", Scope::ServerGlobal)]);
    assert!(changer.recv_timeout(SOON).is_err());
    let later = elsewhere(dir.path(), &[("my", Scope::ObjectsOnly)]);
    assert!(later.recv_timeout(SOON).is_err());
    drop(first);
    let held = changer.recv_timeout(LATE).unwrap();
    assert!(later.recv_timeout(SOON).is_err());
    drop(held);
    assert!(later.recv_timeout(LATE).is_ok());
}

/// A long reader lets the exclusive taker that waits for it go between two of its steps, and goes on once that one ends.
#[test]
fn a_long_reader_lets_a_waiting_changer_pass_between_its_steps() {
    let dir = tempfile::tempdir().unwrap();
    let mut long = process(dir.path());
    long.take(&[("my", Scope::ObjectsOnly), ("pg", Scope::ObjectsOnly)])
        .unwrap();
    long.let_waiters_pass();
    let changer = elsewhere(dir.path(), &[("my", Scope::ServerGlobal)]);
    assert!(changer.recv_timeout(SOON).is_err());
    let (sent, again) = channel();
    std::thread::spawn(move || {
        long.let_waiters_pass();
        let _ = sent.send(long);
    });
    let held = changer.recv_timeout(LATE).unwrap();
    assert!(again.recv_timeout(SOON).is_err());
    drop(held);
    let long = again.recv_timeout(LATE).unwrap();
    let next = elsewhere(dir.path(), &[("pg", Scope::ServerGlobal)]);
    assert!(next.recv_timeout(SOON).is_err());
    drop(long);
    assert!(next.recv_timeout(LATE).is_ok());
}

/// A process of many cells keeps its locks between the steps of one of them.
#[test]
fn a_process_of_many_cells_gives_no_lock_away_between_steps() {
    let dir = tempfile::tempdir().unwrap();
    let mut many = Locks::in_dir(dir.path(), false);
    many.take(&[("my", Scope::ServerGlobal)]).unwrap();
    let reader = elsewhere(dir.path(), &[("my", Scope::ObjectsOnly)]);
    many.let_waiters_pass();
    assert!(reader.recv_timeout(SOON).is_err());
}

/// A cell waits for a Python tool that holds its server alone: both sides take the same file.
#[test]
fn a_cell_waits_for_the_python_tool_that_changes_its_server() {
    let dir = tempfile::tempdir().unwrap();
    let tool = "import sys, pathlib; from dev.pytools import stand_lock\n\
                with stand_lock.hold('my', alone=True, root=pathlib.Path(sys.argv[1])):\n\
                \x20   print('held', flush=True); sys.stdin.read()";
    let mut child = Command::new("python3")
        .args(["-c", tool])
        .arg(dir.path())
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut said)
        .unwrap();
    assert_eq!(said, "held\n");
    let reader = elsewhere(dir.path(), &[("my", Scope::ObjectsOnly)]);
    assert!(reader.recv_timeout(SOON).is_err());
    drop(child.stdin.take());
    assert!(reader.recv_timeout(LATE).is_ok());
    assert!(child.wait().unwrap().success());
}

/// A second declaration may repeat an entry or go on in name order; raising a lock or going back is refused by name.
#[test]
fn a_later_declaration_that_could_wait_for_ever_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut cell = process(dir.path());
    cell.take(&[("my", Scope::ObjectsOnly)]).unwrap();
    cell.take(&[("my", Scope::ObjectsOnly), ("pg", Scope::ServerGlobal)])
        .unwrap();
    cell.take(&[("pg", Scope::ObjectsOnly)]).unwrap();
    assert_eq!(
        cell.take(&[("my", Scope::ServerGlobal)]),
        Err(Refused::Raise {
            container: "my".into()
        })
    );
    assert_eq!(
        cell.take(&[("duck", Scope::ObjectsOnly)]),
        Err(Refused::OutOfOrder {
            container: "duck".into(),
            held: "pg".into()
        })
    );
}

/// A process of many cells takes an entry out of order when it is free and stops, naming it, when it is not.
#[test]
fn a_process_of_many_cells_never_waits_out_of_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut many = Locks::in_dir(dir.path(), false);
    many.take(&[("pg", Scope::ObjectsOnly)]).unwrap();
    many.take(&[("my", Scope::ObjectsOnly)]).unwrap();
    let mut other = process(dir.path());
    other.take(&[("duck", Scope::ServerGlobal)]).unwrap();
    assert_eq!(
        many.take(&[("duck", Scope::ObjectsOnly)]),
        Err(Refused::Busy {
            container: "duck".into()
        })
    );
}

/// The container that publishes a port is found in docker's own listing; a port nobody publishes has none.
#[test]
fn the_publisher_of_a_port_is_read_from_the_docker_listing() {
    let listing = "rivet-mysql-1\t33060/tcp, 0.0.0.0:3306->3306/tcp, [::]:3306->3306/tcp\n\
                   rivet-minio-1\t127.0.0.1:9000-9001->9000-9001/tcp\tminio\n\
                   rivet-duckdb\t\n";
    let of = |port| publisher_of(listing, port);
    assert_eq!(of(3306), Some(("rivet-mysql-1", "")));
    assert_eq!(of(9001), Some(("rivet-minio-1", "minio")));
    assert_eq!(of(33060), None);
    assert_eq!(of(330), None);
}

/// A server that answers through a tunnel is refused, and the gate reads the refusal as a stand fault.
#[test]
fn an_address_no_local_container_publishes_is_refused() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let entry = stand().entry("mysql").unwrap();
    let at =
        |listing: Result<String, String>, host: &str, port| entry.publisher_at(host, port, listing);
    let published = format!("rivet-mysql-1\t127.0.0.1:{port}->3306/tcp\n");
    assert_eq!(
        at(Ok(published.clone()), "127.0.0.1", port).unwrap(),
        "rivet-mysql-1"
    );
    let of_service = |service: &str| {
        let listing = format!("rivet-x-1\t127.0.0.1:{port}->3306/tcp\t{service}\n");
        at(Ok(listing), "127.0.0.1", port)
    };
    assert_eq!(of_service("mysql").unwrap(), "rivet-x-1");
    let stranger = of_service("mysql-replica-stmt").unwrap_err();
    assert!(matches!(stranger, Down::Stranger { .. }), "{stranger}");
    assert!(
        stranger.to_string().contains("`mysql-replica-stmt`"),
        "{stranger}"
    );
    for listing in [Ok(String::new()), Err("docker is not runnable".to_string())] {
        assert!(matches!(
            at(listing, "127.0.0.1", port),
            Err(Down::Elsewhere { .. })
        ));
    }
    let closed = rivet_core::facade::test_stub::CLOSED_PORT;
    assert_eq!(
        at(Ok(String::new()), "127.0.0.1", closed).unwrap(),
        entry.container
    );
}
