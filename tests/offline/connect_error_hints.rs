//! A wrong host in `url:` must be named as such, not surfaced as the driver's text.
//! `.invalid` never resolves (RFC 6761) and the refusing servers are fakes on loopback, so these need no stand.

use rivet::config::SourceType;

fn init_error(url: &str) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rivet"))
        .args(["init", "--source", url, "--tls", "disable"])
        .output()
        .expect("spawn rivet");
    assert!(
        !out.status.success(),
        "init against an unreachable host must fail: {url}"
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A URL of the engine at a host that never resolves.
fn unresolvable_url(engine: SourceType) -> &'static str {
    match engine {
        SourceType::Postgres => "postgresql://u:p@nosuch-host.invalid:5432/db",
        SourceType::Mysql => "mysql://u:p@nosuch-host.invalid:3306/db",
        SourceType::Mssql => "sqlserver://u:p@nosuch-host.invalid:1433/db",
        SourceType::Oracle => "oracle://u:p@nosuch-host.invalid:1521/db",
        SourceType::Mongo => "mongodb://nosuch-host.invalid:27017/db?serverSelectionTimeoutMS=700",
    }
}

/// Every engine names a host that does not resolve and points at `url:`.
#[test]
fn an_unresolvable_host_is_named_on_every_engine() {
    let built = |engine: &SourceType| cfg!(feature = "oracle") || *engine != SourceType::Oracle;
    for url in SourceType::ALL
        .into_iter()
        .filter(built)
        .map(unresolvable_url)
    {
        let said = init_error(url);
        assert!(
            said.contains("cannot resolve host `nosuch-host.invalid`"),
            "{url} must name the host:\n{said}"
        );
        assert!(
            said.contains("check the host name in `url:`"),
            "{url} must point at the fix:\n{said}"
        );
    }
}

#[test]
fn a_closed_port_names_the_endpoint() {
    let said = init_error("postgresql://u:p@127.0.0.1:1/db");
    assert!(
        said.contains("nothing is listening on 127.0.0.1:1"),
        "{said}"
    );
}

/// A server that accepts the connect and stays silent gave no answer on any engine, and the longest login wait is a minute.
#[test]
fn a_silent_server_gave_no_answer_on_any_engine() {
    let built = |engine: &SourceType| cfg!(feature = "oracle") || *engine != SourceType::Oracle;
    std::thread::scope(|each| {
        for engine in SourceType::ALL.into_iter().filter(built) {
            each.spawn(move || {
                let port = listening(Peer::Silent);
                let url = unresolvable_url(engine);
                let (scheme, rest) = url.split_once("://").expect("a URL");
                let login = rest.split_once('@').map_or("", |_| "u:p@");
                let started = std::time::Instant::now();
                let said = init_error(&format!("{scheme}://{login}127.0.0.1:{port}/db"));
                let waited = started.elapsed().as_secs();
                assert!(
                    said.contains(&format!("no answer from 127.0.0.1:{port} \u{2014} ")),
                    "{engine:?}: {said}"
                );
                assert!(waited < 90, "{engine:?} waited {waited} s");
            });
        }
    });
}

/// The TLS-required refusal of a remote host logs its error line under the `rivet::connect` target.
#[test]
fn the_tls_required_refusal_logs_under_the_connect_target() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rivet"))
        .args(["init", "--source", "postgresql://u:p@203.0.113.9:5432/db"])
        .output()
        .expect("spawn rivet");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{said}");
    let line = said
        .lines()
        .find(|l| l.contains("TLS required"))
        .unwrap_or_else(|| panic!("no TLS-required line:\n{said}"));
    assert!(line.contains(" ERROR rivet::connect]"), "{line}");
}

/// What a fake server on loopback does with each client.
#[derive(Clone)]
enum Peer {
    /// Nobody listens on the port.
    Closed,
    /// It closes the connection at once.
    HangsUp,
    /// It never says a word.
    Silent,
    /// It answers the first message, or the connect alone when `reads` is false, with `bytes`.
    Says { reads: bool, bytes: Vec<u8> },
}

/// The port a server that behaves as `peer` listens on.
fn listening(peer: Peer) -> u16 {
    use std::io::{Read as _, Write as _};
    if matches!(peer, Peer::Closed) {
        return rivet_core::facade::test_stub::CLOSED_PORT;
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    let port = listener.local_addr().expect("its address").port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for client in listener.incoming() {
            let mut client = client.expect("a client");
            match &peer {
                Peer::Closed | Peer::HangsUp => {}
                Peer::Silent => held.push(client),
                Peer::Says { reads, bytes } => {
                    if *reads {
                        let _any = client.read(&mut [0; 4096]);
                    }
                    client.write_all(bytes).ok();
                    client.shutdown(std::net::Shutdown::Write).ok();
                    let _any = client.read(&mut [0; 4096]);
                }
            }
        }
    });
    port
}

/// A PostgreSQL, Oracle or MySQL server that refuses the connect with its error `code`: a SQLSTATE, an error number or a listener's.
fn refuses(engine: SourceType, code: &str) -> Peer {
    let short = |n: usize| u16::try_from(n).expect("a short message").to_be_bytes();
    let bytes = if engine == SourceType::Postgres {
        let text = format!("SFATAL\0VFATAL\0C{code}\0Mno\0\0");
        [b"E\0\0", &short(text.len() + 4)[..], text.as_bytes()].concat()
    } else if engine == SourceType::Oracle {
        let text = format!("(DESCRIPTION=(ERR={code}))");
        let sized = [&short(text.len() + 12)[..], &[0, 0, 4, 0, 0, 0, 0, 0]].concat();
        [&sized[..], &short(text.len()), text.as_bytes()].concat()
    } else {
        let text = b"#HY000no";
        let number: u16 = code.parse().expect("an error number");
        let [_, size] = short(text.len() + 3);
        let head = [&[size, 0, 0, 0, 0xff], &number.to_le_bytes()[..]].concat();
        [&head[..], text].concat()
    };
    Peer::Says {
        reads: engine != SourceType::Mysql,
        bytes,
    }
}

/// The dials a fake server can fail on `engine`: how it behaves, how the verdict starts and the exit.
fn failed_dials(engine: SourceType) -> Vec<(Peer, &'static str, i32)> {
    let mut dials = vec![
        (Peer::Closed, "nothing is listening on AT", 2),
        (Peer::HangsUp, "no answer from AT", 2),
    ];
    let [login, database, busy] = match engine {
        SourceType::Postgres => ["28P01", "3D000", "53300"],
        SourceType::Mysql => ["1130", "1049", "1040"],
        SourceType::Oracle => ["1017", "12514", "12520"],
        SourceType::Mssql => return dials,
        SourceType::Mongo => {
            dials.push((Peer::Silent, "no answer from AT", 2));
            return dials;
        }
    };
    dials.extend([
        (refuses(engine, login), "AT refused the login", 1),
        (refuses(engine, database), "AT does not open the ", 1),
        (refuses(engine, busy), "AT takes no new connection now", 2),
    ]);
    dials
}

/// The config of a full and of a CDC export of `engine` at `port` of this machine.
fn configs(engine: SourceType, port: u16, dir: &std::path::Path) -> [String; 2] {
    let here = dir.display();
    let (login, rest) = unresolvable_url(engine)
        .split_once("nosuch-host.invalid:")
        .expect("a host");
    let database = rest.split_once('/').expect("a database").1;
    let url = format!("{login}127.0.0.1:{port}/{database}");
    let kind = format!("{engine:?}").to_lowercase();
    let cdc = if engine == SourceType::Postgres {
        "slot: s".to_string()
    } else if engine == SourceType::Mssql {
        format!("checkpoint: {here}/ck, capture_instance: dbo_t")
    } else {
        format!("checkpoint: {here}/ck")
    };
    [
        "mode: full".to_string(),
        format!("mode: cdc\n    cdc: {{{cdc}, until_current: true}}"),
    ]
    .map(|mode| {
        format!(
            "source: {{type: {kind}, url: '{url}', tls: {{mode: disable}}, \
             tuning: {{max_retries: 0}}}}\nexports:\n  - name: x\n    table: t\n    \
             {mode}\n    format: parquet\n    \
             destination: {{type: local, path: {here}/out}}\n"
        )
    })
}

/// The exit and the words of `command` over the config of `engine` that `mode` picks from [`configs`].
fn told_by(engine: SourceType, port: u16, mode: usize, command: &str) -> (Option<i32>, String) {
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("rivet.yaml");
    let config = &configs(engine, port, dir.path())[mode];
    std::fs::write(&path, config).expect("write the config");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rivet"))
        .args([command, "-c"])
        .arg(&path)
        .current_dir(dir.path())
        .output()
        .expect("spawn rivet");
    let said = [out.stdout, out.stderr].concat();
    let said = String::from_utf8_lossy(&said);
    (
        out.status.code(),
        format!("{engine:?} {command}\n{config}\n{said}"),
    )
}

/// Every command says the same verdict and advice of a failed dial and exits by its cause.
fn every_command_agrees(engine: SourceType, peer: Peer, verdict: &str, exit: i32) {
    let port = listening(peer);
    let verdict = verdict.replace("AT", &format!("127.0.0.1:{port}"));
    let commands = [
        (0, "run"),
        (0, "check"),
        (0, "plan"),
        (0, "doctor"),
        (1, "run"),
        (1, "check"),
    ];
    let told = std::thread::scope(|scope| {
        commands
            .map(|(mode, command)| scope.spawn(move || told_by(engine, port, mode, command)))
            .map(|cell| cell.join().expect("a command"))
    });
    let (_, run) = &told[0];
    let told_after = run.split(&verdict).nth(1);
    let advice = told_after.and_then(|t| t.split(" (driver: ").next()?.split(" \u{2014} ").nth(1));
    let advice = advice.unwrap_or_else(|| panic!("no `{verdict}` with an advice\n{run}"));
    for (code, cell) in &told {
        assert_eq!(*code, Some(exit), "{cell}");
        assert!(cell.contains(&verdict), "{verdict}\n{cell}");
        assert!(cell.contains(advice), "{advice}\n{cell}");
    }
}

/// A server that is not there, hangs up, stays silent or refuses is told by one verdict, one advice and one exit on every engine and command.
#[test]
fn every_command_names_the_cause_of_a_failed_dial_alike() {
    for engine in SourceType::ALL {
        if cfg!(feature = "oracle") || engine != SourceType::Oracle {
            std::thread::scope(|scope| {
                for (peer, verdict, exit) in failed_dials(engine) {
                    scope.spawn(move || every_command_agrees(engine, peer, verdict, exit));
                }
            });
        }
    }
}
