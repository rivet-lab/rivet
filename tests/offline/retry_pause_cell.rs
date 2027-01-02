//! The release retry pause, graded through the shipped binary: a token endpoint that answers 503 three times is asked again only after 400, 800 and 1600 ms.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// The waits `rivet` must spend before retries 1, 2 and 3 of one request in a release build.
const RELEASE_PAUSES: [Duration; 3] = [
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1600),
];

/// How many times its schedule a pause may run on a loaded machine: a bound that only a wrong schedule crosses.
const SLACK: u32 = 10;

/// Token requests answered 503 before the stub mints.
const REFUSED_MINTS: usize = 3;

/// Each request the stub saw: when it arrived and its request line.
type Seen = Arc<Mutex<Vec<(Instant, String)>>>;

/// Read one request off `stream`, record it, and answer it: 503 to the first token requests, a token after, an empty bucket listing otherwise.
fn answer(mut stream: TcpStream, seen: &Seen) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).unwrap();
        if header.trim().is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let line = line.trim().to_string();
    let tokens_before = {
        let mut seen = seen.lock().unwrap();
        let before = seen.iter().filter(|(_, l)| l.contains(" /token ")).count();
        seen.push((Instant::now(), line.clone()));
        before
    };
    let (status, reply) = match (line.contains(" /token "), tokens_before < REFUSED_MINTS) {
        (true, true) => ("503 Service Unavailable", String::new()),
        (true, false) => (
            "200 OK",
            r#"{"access_token":"ya29.stub","expires_in":3600,"token_type":"Bearer"}"#.to_string(),
        ),
        (false, _) => ("200 OK", r#"{"kind":"storage#objects"}"#.to_string()),
    };
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    )
    .unwrap();
}

/// Whether `name` is a variable cargo or build.rs gives this test about its own package; passed on to a nested build it would mark the shared build directory stale.
fn of_the_test_package(name: &str) -> bool {
    name.starts_with("CARGO_PKG_")
        || name.starts_with("CARGO_MANIFEST_")
        || matches!(name, "OUT_DIR" | "RIVET_GIT_SHA")
}

/// The `rivet` binary built from the normal dependencies only, so `rivet-core/testkit` (a dev-dependency a test build unifies in) is off and the 1 ms wait cap is not compiled; it shares the build directory of the test build, so only the workspace crates compile, and lands apart from the binary the other tests run.
fn release_rivet() -> &'static Path {
    static BIN: OnceLock<std::path::PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let target = root.join("target/retry-pause-cell");
        let mut cargo = std::process::Command::new(env!("CARGO"));
        for (name, _) in std::env::vars_os() {
            if name.to_str().is_some_and(of_the_test_package) {
                cargo.env_remove(name);
            }
        }
        let built = cargo
            .args(["build", "--quiet", "-p", "rivet-cli", "--bin", "rivet"])
            .arg("--target-dir")
            .arg(&target)
            .env("CARGO_BUILD_BUILD_DIR", root.join("target"))
            .current_dir(root)
            .env_remove("CARGO_ENCODED_RUSTFLAGS")
            .status()
            .unwrap();
        assert!(built.success(), "building rivet without dev-dependencies");
        target.join("debug/rivet")
    })
}

/// A stub on 127.0.0.1 that answers every connection in turn; its port and what it saw.
fn stub() -> (u16, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Seen = Arc::default();
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            answer(stream.unwrap(), &log);
        }
    });
    (port, seen)
}

/// A config whose load reads a GCS prefix on the stub, and a state that recorded the export's columns, in `dir`.
fn write_project(dir: &Path, port: u16) {
    std::fs::write(
        dir.join("c.yaml"),
        format!(
            "source:\n  type: postgres\n  url: \"postgresql://u@127.0.0.1:1/db\"\nload:\n  target: bigquery\n  project: p\n  dataset: d\n  pk: [id]\nexports:\n  - name: t\n    query: \"SELECT 1 AS id\"\n    mode: full\n    format: parquet\n    destination:\n      type: gcs\n      bucket: b\n      prefix: t/\n      endpoint: http://127.0.0.1:{port}\n"
        ),
    )
    .unwrap();
    let pem = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/destination_credential/test_rsa_pkcs8.pem"),
    )
    .unwrap();
    let key = serde_json::json!({
        "type": "service_account",
        "client_email": "retry-pause@p.iam.gserviceaccount.com",
        "private_key": pem,
        "token_uri": format!("http://127.0.0.1:{port}/token"),
    });
    std::fs::write(dir.join("key.json"), key.to_string()).unwrap();
    let state = rivet::state::StateStore::open_at_path(&dir.join(".rivet_state.db")).unwrap();
    let id = rivet::state::LoadSpecColumn {
        name: "id".into(),
        source_type: "int8".into(),
        rivet_type: rivet_core::facade::types::RivetType::Int64,
        fidelity: rivet_core::facade::types::TypeFidelity::Exact,
        nullable: false,
        warnings: Vec::new(),
        finer_than_microsecond: false,
        in_read_key: false,
    };
    state
        .load_specs()
        .record_load_spec("t", None, "", &[id], Some(&["id".to_string()]), "run-1")
        .unwrap();
}

#[test]
fn a_release_rivet_waits_the_production_schedule_between_token_retries() {
    let dir = tempfile::tempdir().unwrap();
    let (port, seen) = stub();
    write_project(dir.path(), port);
    let out = std::process::Command::new(release_rivet())
        .args(["load", "-c", "c.yaml"])
        .current_dir(dir.path())
        .env_clear()
        .env("HOME", dir.path())
        .env(
            "GOOGLE_APPLICATION_CREDENTIALS",
            dir.path().join("key.json"),
        )
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let seen = seen.lock().unwrap().clone();
    let lines: Vec<&str> = seen.iter().map(|(_, l)| l.as_str()).collect();
    assert!(
        out.status.success() && text.contains("up to date"),
        "{lines:?}\n{text}"
    );
    let tokens: Vec<Instant> = seen
        .iter()
        .filter(|(_, l)| l.contains(" /token "))
        .map(|(at, _)| *at)
        .collect();
    assert_eq!(tokens.len(), REFUSED_MINTS + 1, "{lines:?}");
    assert!(
        lines.iter().any(|l| l.contains("/storage/v1/b/b/o")),
        "{lines:?}"
    );
    let pauses: Vec<Duration> = tokens.windows(2).map(|w| w[1] - w[0]).collect();
    for (pause, scheduled) in pauses.iter().zip(RELEASE_PAUSES) {
        assert!(
            *pause >= scheduled && *pause <= scheduled * SLACK,
            "pauses {pauses:?}, release schedule {RELEASE_PAUSES:?} (each at least its schedule)"
        );
    }
}
