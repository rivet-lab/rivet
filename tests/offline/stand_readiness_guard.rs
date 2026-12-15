//! Readiness is owned by the stand entry (ADR-0043 H2): a port held by another server is DOWN naming both identities, and every stand container declares its health and its restart policy.

use super::stand::readiness::{Down, Readiness, Version, outside_registry};
use super::stand::{self, Stand};
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;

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

/// A stand of one MySQL entry running `image`, published on `port`.
fn mysql_stand(image: &str, port: u16) -> Stand {
    let text = format!(
        "x-stand:\n  project: fixture\n  services:\n    mysql:\n      role: batch\n      engine: mysql\n      dsn: \"mysql://rivet:rivet@{{addr}}/rivet\"\nservices:\n  mysql:\n    image: {image}\n    ports:\n      - \"127.0.0.1:{port}:3306\"\n"
    );
    match Stand::parse(&[("fixture/docker-compose.yaml", &text)]) {
        Ok(stand) => stand,
        Err(e) => panic!("{e}"),
    }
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

#[test]
fn every_stand_container_declares_its_health_and_the_root_file_its_restart_policy() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut without_health = Vec::new();
    let mut without_restart = Vec::new();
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
            if !service.healthcheck {
                without_health.push(format!("{rel}:{}", service.name));
            }
            if rel == "docker-compose.yaml" && service.restart.as_deref() != Some("unless-stopped")
            {
                without_restart.push(service.name.clone());
            }
        }
    }
    assert_eq!(
        without_health,
        Vec::<String>::new(),
        "a stand container without a healthcheck: readiness has no definition for it"
    );
    assert_eq!(
        without_restart,
        Vec::<String>::new(),
        "a root stand container without `restart: unless-stopped`"
    );
}
