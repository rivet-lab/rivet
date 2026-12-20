//! Readiness is owned by the stand entry (ADR-0043 H2): a port held by another server is DOWN naming both identities on every engine with a reader, and every stand container declares its health.

use super::need;
use super::stand::readiness::{Down, Readiness, Version, outside_registry, require_open, tcp_open};
use super::stand::{self, Entry, Stand, Subject};
use super::stand_registry_guard::env;
use mongodb::bson::{self, Document, doc};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;

const PG_SSL_REQUEST: [u8; 4] = 80_877_103_i32.to_be_bytes();
const MONGO_OP_MSG: i32 = 2013;
const STRANGER_CHILD: &str = "RIVET_TEST_STRANGER_CHILD";
const STRANGER_MARK: &str = "RIVET-STRANGER";

/// A server on a free loopback port that greets every connection with `greeting` and closes.
fn fake_server(greeting: Vec<u8>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let port = listener.local_addr().expect("local addr").port();
    std::thread::spawn(move || {
        for mut client in listener.incoming().flatten() {
            let _ = client.write_all(&greeting);
        }
    });
    port
}

/// A server on a free loopback port that runs `session` on every connection, each on its own thread.
fn fake_session(session: fn(&mut TcpStream, &str) -> io::Result<()>, version: String) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let port = listener.local_addr().expect("local addr").port();
    std::thread::spawn(move || {
        for mut client in listener.incoming().flatten() {
            let version = version.clone();
            std::thread::spawn(move || session(&mut client, &version));
        }
    });
    port
}

/// A body of `len` bytes, where `len` counts the 4-byte length word before it.
fn read_after_length(
    socket: &mut TcpStream,
    len: [u8; 4],
    big_endian: bool,
) -> io::Result<Vec<u8>> {
    let len = if big_endian {
        u32::from_be_bytes(len)
    } else {
        u32::from_le_bytes(len)
    };
    let len = usize::try_from(len).map_err(io::Error::other)?;
    let mut body = vec![0u8; len.saturating_sub(4)];
    socket.read_exact(&mut body)?;
    Ok(body)
}

/// One PostgreSQL backend message: its tag, its length and its body.
fn pg_message(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
    out.push(tag);
    let len = u32::try_from(body.len() + 4).expect("a short message");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
}

/// A PostgreSQL server that trusts every login and answers `SHOW server_version` with `version`.
fn postgres_session(socket: &mut TcpStream, version: &str) -> io::Result<()> {
    loop {
        let mut len = [0u8; 4];
        socket.read_exact(&mut len)?;
        let startup = read_after_length(socket, len, true)?;
        if startup.get(..4) != Some(&PG_SSL_REQUEST[..]) {
            break;
        }
        socket.write_all(b"N")?;
    }
    let mut out = Vec::new();
    pg_message(&mut out, b'R', &0u32.to_be_bytes());
    pg_message(
        &mut out,
        b'S',
        &[b"server_version\0", version.as_bytes(), b"\0"].concat(),
    );
    pg_message(&mut out, b'K', &[0u8; 8]);
    pg_message(&mut out, b'Z', b"I");
    socket.write_all(&out)?;
    loop {
        let mut head = [0u8; 5];
        socket.read_exact(&mut head)?;
        let [tag, a, b, c, d] = head;
        read_after_length(socket, [a, b, c, d], true)?;
        match tag {
            b'Q' => {
                let mut out = Vec::new();
                let mut field = b"server_version\0".to_vec();
                field.extend_from_slice(&0u32.to_be_bytes());
                field.extend_from_slice(&0u16.to_be_bytes());
                field.extend_from_slice(&25u32.to_be_bytes());
                field.extend_from_slice(&(-1i16).to_be_bytes());
                field.extend_from_slice(&(-1i32).to_be_bytes());
                field.extend_from_slice(&0u16.to_be_bytes());
                pg_message(&mut out, b'T', &[&1u16.to_be_bytes()[..], &field].concat());
                let text = version.as_bytes();
                let width = u32::try_from(text.len()).expect("a short version");
                pg_message(
                    &mut out,
                    b'D',
                    &[&1u16.to_be_bytes()[..], &width.to_be_bytes(), text].concat(),
                );
                pg_message(&mut out, b'C', b"SHOW\0");
                pg_message(&mut out, b'Z', b"I");
                socket.write_all(&out)?;
            }
            b'X' => return Ok(()),
            _ => {}
        }
    }
}

/// The reply of a standalone MongoDB server running `version` to `command`.
fn mongo_reply(command: &Document, version: &str) -> Document {
    match command.keys().next().map(String::as_str) {
        Some("buildInfo" | "buildinfo") => doc! { "version": version, "ok": 1.0 },
        Some("hello" | "isMaster" | "ismaster") => doc! {
            "isWritablePrimary": true,
            "ismaster": true,
            "helloOk": true,
            "maxBsonObjectSize": 16_777_216,
            "maxMessageSizeBytes": 48_000_000,
            "maxWriteBatchSize": 100_000,
            "localTime": bson::DateTime::now(),
            "minWireVersion": 0,
            "maxWireVersion": 21,
            "ok": 1.0,
        },
        _ => doc! { "ok": 1.0 },
    }
}

/// A MongoDB server that speaks OP_MSG and answers `buildInfo` with `version`.
fn mongo_session(socket: &mut TcpStream, version: &str) -> io::Result<()> {
    loop {
        let mut len = [0u8; 4];
        socket.read_exact(&mut len)?;
        let rest = read_after_length(socket, len, false)?;
        let (Some(request_id), Some(op_code), Some(sections)) =
            (rest.get(..4), rest.get(8..12), rest.get(17..))
        else {
            return Err(io::Error::other("a short MongoDB message"));
        };
        if op_code != MONGO_OP_MSG.to_le_bytes() {
            return Err(io::Error::other(format!("not OP_MSG: {op_code:?}")));
        }
        let command = Document::from_reader(sections).map_err(io::Error::other)?;
        let mut body = vec![0u8; 5];
        mongo_reply(&command, version)
            .to_writer(&mut body)
            .map_err(io::Error::other)?;
        let total = u32::try_from(body.len() + 16).expect("a short reply");
        let mut out = total.to_le_bytes().to_vec();
        out.extend_from_slice(&1u32.to_le_bytes());
        out.extend_from_slice(request_id);
        out.extend_from_slice(&MONGO_OP_MSG.to_le_bytes());
        out.extend_from_slice(&body);
        socket.write_all(&out)?;
    }
}

/// A MySQL protocol v10 greeting announcing `version`.
fn mysql_greeting(version: &str) -> Vec<u8> {
    let mut payload = vec![10u8];
    payload.extend_from_slice(version.as_bytes());
    payload.push(0);
    payload.extend_from_slice(&[1, 0, 0, 0]);
    let len = u32::try_from(payload.len()).expect("a short greeting");
    let mut packet = len.to_le_bytes()[..3].to_vec();
    packet.push(0);
    packet.extend_from_slice(&payload);
    packet
}

/// A stand of one `engine` entry named `engine`, running `image`, published on `port`, with `dsn` when given.
fn entry_stand(engine: &str, image: &str, dsn: Option<&str>, port: u16) -> Stand {
    let dsn = dsn
        .map(|d| format!("      dsn: \"{d}\"\n"))
        .unwrap_or_default();
    let text = format!(
        "x-stand:\n  project: fixture\n  services:\n    {engine}:\n      role: batch\n      seed: {{files: [seeds/{engine}.sql], read_back: rows}}\n      engine: {engine}\n{dsn}services:\n  {engine}:\n    image: {image}\n    restart: unless-stopped\n    healthcheck: {{test: [CMD, \"true\"]}}\n    ports:\n      - \"127.0.0.1:{port}:1\"\n"
    );
    match Stand::parse(&[("fixture/docker-compose.yaml", &text)]) {
        Ok(stand) => stand,
        Err(e) => panic!("{e}"),
    }
}

/// A stand of one MySQL entry running `image`, published on `port`.
fn mysql_stand(image: &str, port: u16) -> Stand {
    entry_stand(
        "mysql",
        image,
        Some("mysql://rivet:rivet@{addr}/rivet"),
        port,
    )
}

/// A wire the entry logs in to before it can ask who answers: the engine label, the fixture DSN, a fake server, a running image and a stale answer.
struct LoginWire {
    engine: &'static str,
    dsn: &'static str,
    session: fn(&mut TcpStream, &str) -> io::Result<()>,
    image: &'static str,
    own: &'static str,
    stale: &'static str,
}

const LOGIN_WIRES: [LoginWire; 2] = [
    LoginWire {
        engine: "postgres",
        dsn: "postgresql://rivet:rivet@{addr}/rivet",
        session: postgres_session,
        image: "postgres:16.14@sha256:00",
        own: "16.14 (Debian 16.14-1.pgdg120+1)",
        stale: "12.22 (Debian 12.22-1.pgdg120+1)",
    },
    LoginWire {
        engine: "mongo",
        dsn: "mongodb://{addr}",
        session: mongo_session,
        image: "mongo:7.0.37@sha256:00",
        own: "7.0.37",
        stale: "5.0.31",
    },
];

/// The fake server of `wire` answering as `version`, and the readiness of a fixture entry on its port, with the wire's DSN when `dsn`.
fn login_readiness(wire: &LoginWire, version: &'static str, dsn: bool) -> (u16, Readiness) {
    let port = fake_session(wire.session, version.to_string());
    let stand = entry_stand(wire.engine, wire.image, dsn.then_some(wire.dsn), port);
    let readiness = stand
        .entry(wire.engine)
        .expect("the fixture entry")
        .readiness_at("127.0.0.1", port);
    (port, readiness)
}

/// The readiness of the fixture's MySQL entry at its published port.
fn mysql_readiness(stand: &Stand, port: u16) -> Readiness {
    stand
        .entry("mysql")
        .expect("the fixture entry")
        .readiness_at("127.0.0.1", port)
}

#[test]
fn a_port_answering_another_server_is_down_naming_both_identities() {
    let port = fake_server(mysql_greeting("5.7.44"));
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    let tcp = outside_registry("mysql", "127.0.0.1", port);
    println!("tcp probe on 127.0.0.1:{port}: {tcp:?}");
    assert_eq!(tcp, Readiness::Up, "the fake server does not accept");
    let readiness = mysql_readiness(&stand, port);
    println!("entry readiness: {readiness:?}");
    let Readiness::Down(down) = readiness else {
        panic!("a port answering mysql 5.7.44 for an entry running mysql 8.0.46 was ready");
    };
    let text = down.to_string();
    println!("{text}");
    assert!(matches!(down, Down::Stranger { .. }), "{text}");
    assert!(
        text.contains("mysql 8.0.46") && text.contains("mysql 5.7.44"),
        "the refusal does not name both identities: {text}"
    );
}

#[test]
fn a_login_reader_names_a_stale_server_on_every_engine_it_reads() {
    for wire in &LOGIN_WIRES {
        let (port, readiness) = login_readiness(wire, wire.stale, true);
        println!(
            "{} entry readiness on 127.0.0.1:{port}: {readiness:?}",
            wire.engine
        );
        let Readiness::Down(down) = readiness else {
            panic!(
                "{}: a port answering {} for an entry running {} was ready",
                wire.engine, wire.stale, wire.image
            );
        };
        let text = down.to_string();
        println!("{text}");
        let stale = wire.stale.split(' ').next().unwrap_or(wire.stale);
        let own = Version::of_image(wire.image).expect("a versioned fixture image");
        assert!(
            matches!(down, Down::Stranger { .. }),
            "{}: {text}",
            wire.engine
        );
        assert!(
            text.contains(&format!("{} {own}", wire.engine)) && text.contains(stale),
            "{}: {text}",
            wire.engine
        );
    }
}

#[test]
fn a_login_reader_finds_the_entry_on_every_engine_it_reads() {
    for wire in &LOGIN_WIRES {
        let (port, readiness) = login_readiness(wire, wire.own, true);
        assert_eq!(
            readiness,
            Readiness::Up,
            "{} on 127.0.0.1:{port}",
            wire.engine
        );
    }
}

#[test]
fn every_engine_whose_entry_logs_in_has_a_login_wire_and_none_without_a_dsn_is_up() {
    let mut logs_in = Vec::new();
    for engine in rivet::config::SourceType::ALL {
        let port = fake_server(Vec::new());
        let stand = entry_stand(
            engine.label(),
            &format!("{}:1.0", engine.label()),
            None,
            port,
        );
        let readiness = stand
            .entry(engine.label())
            .expect("the fixture entry")
            .readiness_at("127.0.0.1", port);
        if let Readiness::Down(down @ Down::Unanswered { .. }) = &readiness
            && down.to_string().contains("no dsn")
        {
            logs_in.push(engine.label());
        }
    }
    let wires: Vec<&str> = LOGIN_WIRES.iter().map(|w| w.engine).collect();
    assert_eq!(
        logs_in, wires,
        "an engine whose entry logs in has no fake server here, or a wire here names an engine that does not log in"
    );
}

#[test]
fn an_opt_in_entry_skips_only_when_its_port_is_closed() {
    let closed = Down::Closed {
        service: "s".into(),
        addr: "a".into(),
    };
    assert!(Readiness::Up.of_opt_in());
    assert!(!Readiness::Down(closed).of_opt_in());
    let stranger = Down::Stranger {
        service: "s".into(),
        addr: "a".into(),
        want: "w".into(),
        answered: "x".into(),
    };
    let unanswered = Down::Unanswered {
        service: "s".into(),
        addr: "a".into(),
        error: "e".into(),
    };
    let unhealthy = Down::Unhealthy {
        service: "s".into(),
        container: "c".into(),
        status: "unhealthy".into(),
    };
    for down in [stranger, unanswered, unhealthy] {
        let text = down.to_string();
        let caught = std::panic::catch_unwind(|| Readiness::Down(down).of_opt_in());
        assert!(
            caught.is_err(),
            "an opt-in entry that is {text} was skipped as not brought up"
        );
    }
}

#[test]
fn a_port_answering_as_the_entry_is_up() {
    let port = fake_server(mysql_greeting("8.0.46"));
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    assert_eq!(mysql_readiness(&stand, port), Readiness::Up);
}

#[test]
fn a_port_answering_another_protocol_is_down_naming_what_answered() {
    let port = fake_server(b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec());
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    let Readiness::Down(down) = mysql_readiness(&stand, port) else {
        panic!("an HTTP server on a MySQL entry's port was ready");
    };
    let text = down.to_string();
    assert!(matches!(down, Down::Unanswered { .. }), "{text}");
    assert!(text.contains("HTTP/1.1 400"), "{text}");
}

#[test]
fn a_closed_port_is_down_naming_the_address() {
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
        listener.local_addr().expect("local addr").port()
    };
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    let Readiness::Down(down) = mysql_readiness(&stand, port) else {
        panic!("a closed port was ready");
    };
    assert!(matches!(down, Down::Closed { .. }), "{down}");
    assert!(down.to_string().contains(&format!("127.0.0.1:{port}")));
}

/// The one probe every live file asks tells a listening port from a closed one, and a refusal names what was awaited.
#[test]
fn the_shared_probe_tells_a_listening_port_from_a_closed_one() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let port = listener.local_addr().expect("local addr").port();
    assert!(tcp_open(&format!("127.0.0.1:{port}")));
    require_open(port, "the fixture");
    drop(listener);
    assert!(!tcp_open(&format!("127.0.0.1:{port}")));
    let refused = std::panic::catch_unwind(|| require_open(port, "the fixture"));
    let message = refused
        .expect_err("a closed port stops the cell")
        .downcast::<String>()
        .expect("the refusal is a text");
    assert_eq!(
        *message,
        format!("fixture: the fixture is not up on :{port}")
    );
}

#[test]
fn the_entry_version_is_the_dotted_tag_of_its_image() {
    let cases = [
        ("server:16.14@sha256:ab", Some("16.14")),
        ("server:7.0.37-jammy@sha256:ab", Some("7.0.37")),
        ("vendor/server:24.8.14.39@sha256:ab", Some("24.8.14.39")),
        (
            "registry.example/vendor/server:2022-CU25-ubuntu-22.04@sha256:ab",
            None,
        ),
        ("vendor/server:23-slim-faststart@sha256:ab", None),
        ("vendor/pooler@sha256:ab", None),
        ("localhost:5000/server", None),
    ];
    for (image, want) in cases {
        assert_eq!(
            Version::of_image(image).map(|v| v.to_string()).as_deref(),
            want,
            "{image}"
        );
    }
    let v = Version::of_image("server:16.14").expect("a version");
    assert!(v.named_in("16.14 (Debian 16.14-1.pgdg120+1)"));
    assert!(v.named_in("PostgreSQL 16.14.2 on x86_64"));
    assert!(!v.named_in("16.1 (Debian 16.1-1)"));
    assert!(
        !Version::of_image("server:16.1")
            .expect("a version")
            .named_in("16.14")
    );
    assert!(!v.named_in("17.2 (Homebrew)"));
    assert!(!v.named_in("pgdg16.14"));
}

#[test]
fn a_pooler_answers_with_its_backend_and_carries_no_version() {
    let stand = stand::stand();
    for entry in stand.entries() {
        if !entry.role.answers_as_itself() {
            assert_eq!(entry.version(), None, "{}", entry.service);
        }
    }
    let postgres = stand.entry("postgres").expect("the postgres entry");
    assert!(postgres.version().is_some(), "{}", postgres.identity());
}

/// A loopback stranger answering as `version` on whichever wire the client speaks, so no entry's wire is chosen for it.
fn serve_any_wire(version: String) -> u16 {
    fake_session(any_wire_session, version)
}

/// The MySQL greeting to a client that waits for the server, else a MongoDB session to an OP_MSG and a PostgreSQL session to any other first message.
fn any_wire_session(socket: &mut TcpStream, version: &str) -> io::Result<()> {
    socket.set_read_timeout(Some(CLIENT_FIRST))?;
    let mut head = [0u8; 16];
    let mut seen = 0;
    for _ in 0..CLIENT_FIRST_TRIES {
        seen = socket.peek(&mut head).unwrap_or(0);
        let [a, b, c, d, ..] = head;
        let declared = usize::try_from(u32::from_be_bytes([a, b, c, d])).unwrap_or(usize::MAX);
        if seen == 0 || seen == head.len() || seen == declared {
            break;
        }
        std::thread::sleep(CLIENT_FIRST / CLIENT_FIRST_TRIES);
    }
    socket.set_read_timeout(None)?;
    if seen == 0 {
        return socket.write_all(&mysql_greeting(version));
    }
    if head.get(12..16) == Some(&MONGO_OP_MSG.to_le_bytes()[..]) {
        return mongo_session(socket, version);
    }
    postgres_session(socket, version)
}

/// How long a stranger waits for a client that speaks first before it greets as MySQL, and in how many looks.
const CLIENT_FIRST: std::time::Duration = std::time::Duration::from_millis(300);
const CLIENT_FIRST_TRIES: u32 = 30;

/// A version no stand image runs.
const STRANGER_VERSION: &str = "0.0.1";

/// The image repository of an image reference: `mysql:8.0.46@sha256:..` is `mysql`.
fn repository(image: &str) -> &str {
    let reference = image.split('@').next().unwrap_or_default();
    match reference.rsplit_once(':') {
        Some((repo, tag)) if !tag.contains('/') => repo,
        Some(_) | None => reference,
    }
}

/// Whether the server an entry's image runs answers as itself, read from the engine entries that run the same image; `None` when no engine entry runs it.
fn kin_answers_as_itself(stand: &Stand, entry: &Entry) -> Result<Option<bool>, String> {
    let Some(repo) = entry.image.as_deref().map(repository) else {
        return Ok(None);
    };
    let kin: std::collections::BTreeSet<bool> = stand
        .entries()
        .iter()
        .filter(|other| matches!(other.subject, Subject::Engine(_)))
        .filter(|other| other.image.as_deref().map(repository) == Some(repo))
        .map(|other| other.role.answers_as_itself())
        .collect();
    match kin.into_iter().collect::<Vec<_>>().as_slice() {
        [] => Ok(None),
        [itself] => Ok(Some(*itself)),
        [_, _, ..] => Err(format!(
            "{}: engine entries running `{repo}` disagree on whether it answers as itself",
            entry.service
        )),
    }
}

/// How an entry was graded against the server its image runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Checked {
    AsItself,
    BehindAPooler,
    ReleaseTrain,
    ByHealth,
    NoEngineImage,
}

/// The grade of one entry: a stranger on its port is refused exactly when the server its image runs answers as itself.
fn grade_entry(stand: &Stand, entry: &Entry, stranger: u16) -> Result<Checked, String> {
    let name = &entry.service;
    let role = entry.role.label();
    let Some(itself) = kin_answers_as_itself(stand, entry)? else {
        return Ok(Checked::NoEngineImage);
    };
    if entry.role.answers_as_itself() != itself {
        return Err(format!(
            "{name}: role `{role}` says answers-as-itself={}, but the engine entries running its image say {itself}",
            entry.role.answers_as_itself()
        ));
    }
    if entry.published_at().is_none() {
        return Ok(Checked::ByHealth);
    }
    let refused = entry.readiness_at("127.0.0.1", stranger);
    let named = matches!(refused, Readiness::Down(Down::Stranger { .. }));
    match (itself, entry.image.as_deref().and_then(Version::of_image)) {
        (false, _) if !named && entry.version().is_none() => Ok(Checked::BehindAPooler),
        (false, _) => Err(format!(
            "{name}: a server behind a pooler was identity-checked: version {:?}, stranger {refused:?}",
            entry.version()
        )),
        (true, None) => Ok(Checked::ReleaseTrain),
        (true, Some(version)) => {
            let own = serve_any_wire(version.to_string());
            let accepted = entry.readiness_at("127.0.0.1", own);
            if named && accepted == Readiness::Up {
                Ok(Checked::AsItself)
            } else {
                Err(format!(
                    "{name}: runs {version} as itself, but its readiness does not tell it from a stranger: stranger {refused:?}, own {accepted:?}"
                ))
            }
        }
    }
}

#[test]
fn every_stand_entry_is_checked_as_the_server_its_image_runs() {
    let stand = stand::stand();
    let stranger = serve_any_wire(STRANGER_VERSION.to_string());
    let grades: Vec<(&Entry, Result<Checked, String>)> = std::thread::scope(|scope| {
        let reads: Vec<_> = stand
            .entries()
            .iter()
            .map(|entry| {
                (
                    entry,
                    scope.spawn(move || grade_entry(stand, entry, stranger)),
                )
            })
            .collect();
        reads
            .into_iter()
            .map(|(entry, read)| (entry, read.join().expect("an entry's grade")))
            .collect()
    });
    let mut wrong = Vec::new();
    for (entry, grade) in &grades {
        println!("{} ({}): {grade:?}", entry.service, entry.role.label());
        if let Err(fault) = grade {
            wrong.push(fault.clone());
        }
    }
    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "stand entries not checked as the server their image runs"
    );
    let unchecked: Vec<&str> = grades
        .iter()
        .filter(|(entry, grade)| {
            entry.role.answers_as_itself()
                && entry.wire().is_some()
                && entry.version().is_some()
                && *grade != Ok(Checked::AsItself)
                && *grade != Ok(Checked::ByHealth)
        })
        .map(|(entry, _)| entry.service.as_str())
        .collect();
    assert_eq!(
        unchecked,
        Vec::<&str>::new(),
        "an entry with a wire and a version that answers as itself and publishes a port was not identity-checked"
    );
}

#[test]
fn every_stand_container_declares_its_health() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut without_health = Vec::new();
    for path in stand::compose_files(root) {
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .into_owned();
        let text = std::fs::read_to_string(&path).expect("read a compose file");
        for service in stand::read_services(&text, &rel) {
            if service.project.is_none() {
                continue;
            }
            if service.healthcheck.is_none() {
                without_health.push(format!("{rel}:{}", service.name));
            }
        }
    }
    assert_eq!(
        without_health,
        Vec::<String>::new(),
        "a stand container without a healthcheck: readiness has no definition for it"
    );
}

/// The message a panicking closure carried.
fn panic_text(f: impl FnOnce() + std::panic::UnwindSafe) -> Option<String> {
    let payload = std::panic::catch_unwind(f).err()?;
    let text = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()));
    Some(text.unwrap_or_default())
}

/// A loopback port nothing listens on.
fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    listener.local_addr().expect("local addr").port()
}

#[test]
fn the_refusal_every_live_test_takes_names_a_stranger_on_the_port() {
    let port = fake_server(mysql_greeting("5.7.44"));
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    let entry = stand.entry("mysql").expect("the fixture entry");
    let tcp = outside_registry("mysql", "127.0.0.1", port);
    assert_eq!(tcp, Readiness::Up, "a bare port check sees a server");
    let published = entry.published_at().expect("a published port");
    let reached = [
        Some(("127.0.0.1", port)),
        Some((published.0.as_str(), published.1)),
    ];
    for at in reached {
        let text = panic_text(|| need::require_entry("Mysql", entry, at))
            .unwrap_or_else(|| panic!("a stranger on {port} passed require_entry at {at:?}"));
        println!("{text}");
        assert!(
            text.contains("mysql 8.0.46") && text.contains("mysql 5.7.44"),
            "the refusal does not name both identities: {text}"
        );
    }
}

#[test]
fn the_refusal_every_live_test_takes_lets_the_entry_itself_through() {
    let port = fake_server(mysql_greeting("8.0.46"));
    let stand = mysql_stand("mysql:8.0.46@sha256:00", port);
    let entry = stand.entry("mysql").expect("the fixture entry");
    need::require_entry("Mysql", entry, Some(("127.0.0.1", port)));
}

#[test]
fn an_opt_in_entry_is_judged_by_the_entry_not_the_port() {
    let port = fake_server(mysql_greeting("5.7.44"));
    let stranger = mysql_stand("mysql:8.0.46@sha256:00", port);
    let text = panic_text(|| {
        need::opt_in_alive(&stranger, "mysql");
    })
    .expect("a stranger on an opt-in port was taken for up or skipped");
    assert!(text.contains("mysql 5.7.44"), "{text}");
    let up = mysql_stand("mysql:5.7.44@sha256:00", port);
    assert!(need::opt_in_alive(&up, "mysql"));
    let down = mysql_stand("mysql:8.0.46@sha256:00", closed_port());
    assert!(!need::opt_in_alive(&down, "mysql"));
    let text = panic_text(|| {
        need::opt_in_alive(&down, "pg18-batch");
    })
    .expect("an entry missing from the registry was skipped");
    assert!(text.contains("pg18-batch"), "{text}");
}

/// Each live helper run against the stand this process reads, one `STRANGER_MARK` line per helper saying whether it refused.
fn probe_every_live_helper(mysql: &str) {
    let helpers: [(&str, &dyn Fn() -> String); 4] = [
        ("require_alive", &|| {
            env::require_alive(env::LiveService::Mysql);
            "returned".to_string()
        }),
        ("needs", &|| {
            need::needs::<need::Mysql>();
            "returned".to_string()
        }),
        ("pg_modern_alive", &|| {
            format!("returned {}", env::pg_modern_alive())
        }),
        ("require_url_reachable", &|| {
            env::require_url_reachable(mysql, "mysql");
            "returned".to_string()
        }),
    ];
    for (helper, run) in helpers {
        let mut verdict = None;
        let refused = panic_text(std::panic::AssertUnwindSafe(|| verdict = Some(run())));
        let verdict = match refused {
            Some(text) => format!("refused {}", text.replace('\n', " ")),
            None => verdict.unwrap_or_default(),
        };
        println!("{STRANGER_MARK} {helper} {verdict}");
    }
}

#[test]
fn every_live_helper_refuses_a_stranger_on_the_entry_port() {
    if let Some(mysql) = std::env::var_os(STRANGER_CHILD) {
        probe_every_live_helper(&mysql.to_string_lossy());
        return;
    }
    let mysql = fake_server(mysql_greeting("5.5.62"));
    let pg18 = fake_session(
        postgres_session,
        "12.22 (Debian 12.22-1.pgdg120+1)".to_string(),
    );
    let test = module_path!()
        .split_once("::")
        .map_or_else(String::new, |(_, module)| {
            format!("{module}::every_live_helper_refuses_a_stranger_on_the_entry_port")
        });
    let out = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(
            STRANGER_CHILD,
            format!("mysql://rivet:rivet@127.0.0.1:{mysql}/rivet"),
        )
        .env("RIVET_MYSQL_PORT", mysql.to_string())
        .env("RIVET_PG18_BATCH_PORT", pg18.to_string())
        .env_remove(need::LIST_VAR)
        .output()
        .expect("run the helpers in a child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    println!("{stdout}");
    for (helper, stranger) in [
        ("require_alive", "mysql 5.5.62"),
        ("needs", "mysql 5.5.62"),
        ("pg_modern_alive", "postgres 12.22"),
        ("require_url_reachable", "mysql 5.5.62"),
    ] {
        let verdict = stdout
            .lines()
            .find_map(|l| Some(l.split_once(&format!("{STRANGER_MARK} {helper} "))?.1))
            .unwrap_or_else(|| panic!("the child printed no verdict of {helper}"));
        assert!(
            verdict.starts_with("refused") && verdict.contains(stranger),
            "{helper} took a stranger answering as {stranger} for the entry: {verdict}"
        );
    }
}
