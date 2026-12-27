//! The need declaration (ADR-0043 S2): one marker per stand entry, a listed line per cell, and a down text the gate grades STAND-DOWN.

use crate::need::{
    Alone, Asked, DOWN_MARK, ENTRIES, InTurn, LIST_MARK, LIST_VAR, Mysql, MysqlCdc, NEXTEST_VAR,
    Needs, Postgres, QUEUE_MARK, Toxiproxy, UP_MARK, answer_line, asked, down_text, list_line,
    list_refusal, needs, queue_line, source_entry, stream_entry, stream_scope, under_nextest,
};
use crate::nonvacuity::require_enumerated;
use crate::stand::readiness::Down;
use crate::stand::{Role, Subject, stand};
use crate::stand_lock::Scope;
use crate::stand_readiness_guard::{fake_server, mysql_greeting};
use rivet::config::SourceType;
use rivet_core::facade::test_stub::CLOSED_PORT;
use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// The gate's own verdict of each text: `stand_health.from_text`, the reader of the `PANIC` regex.
const GATE_VERDICT: &str = "import json, sys\nfrom dev.release_oracle.stand_health import from_text\nprint(json.dumps([from_text(t).kind.value for t in json.load(sys.stdin)]))\n";

/// The verdict `stand_health.from_text` gives each of `texts`.
fn gate_verdicts(texts: &[String]) -> Vec<String> {
    let mut child = Command::new("python3")
        .args(["-c", GATE_VERDICT])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 is a prerequisite of every gate script in this repo");
    let input = serde_json::to_vec(texts).expect("texts serialise");
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(&input)
        .expect("write the texts");
    let out = child.wait_with_output().expect("the gate reader ran");
    assert!(
        out.status.success(),
        "stand_health.from_text failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("one JSON list of verdicts")
}

/// Every stand entry has exactly one marker a cell can name, and every marker names an entry.
#[test]
fn every_stand_entry_has_one_marker() {
    let markers: BTreeSet<&str> = ENTRIES.iter().map(|(_, service)| *service).collect();
    let names: BTreeSet<&str> = ENTRIES.iter().map(|(name, _)| *name).collect();
    let entries: BTreeSet<&str> = stand()
        .entries()
        .iter()
        .map(|e| e.service.as_str())
        .collect();
    require_enumerated(
        entries.len(),
        20,
        "stand entries",
        "read both compose files",
    );
    assert_eq!(markers.len(), ENTRIES.len(), "a service has two markers");
    assert_eq!(names.len(), ENTRIES.len(), "a marker name is used twice");
    let unnamed: Vec<_> = entries.difference(&markers).collect();
    let stale: Vec<_> = markers.difference(&entries).collect();
    assert!(
        unnamed.is_empty() && stale.is_empty(),
        "tests/common/need.rs `stand_entries!` and the x-stand entries differ: no marker for {unnamed:?}; no entry for {stale:?}"
    );
}

/// Every down text the declaration can print, one per `Down` cause for every entry, is graded DOWN by the gate.
#[test]
fn the_down_text_is_what_the_gate_reads_as_stand_down() {
    let registry = stand();
    let texts: Vec<String> = ENTRIES
        .iter()
        .flat_map(|(name, service)| {
            let entry = registry
                .entry(service)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            let hint = entry.start_hint();
            let (host, port) = entry
                .primary
                .as_ref()
                .map_or(("", 0), |p| (p.host_ip.as_str(), p.host_port));
            let service = entry.service.clone();
            let addr = format!("{host}:{port}");
            [
                Down::Closed {
                    service: service.clone(),
                    addr: addr.clone(),
                },
                Down::Unanswered {
                    service: service.clone(),
                    addr: addr.clone(),
                    error: "not the MySQL protocol".into(),
                },
                Down::Stranger {
                    service: service.clone(),
                    addr: addr.clone(),
                    want: entry.identity(),
                    answered: "another server".into(),
                },
                Down::Elsewhere {
                    service: service.clone(),
                    addr,
                    why: "no container of this machine publishes it".into(),
                },
                Down::Unhealthy {
                    service,
                    container: entry.container.clone(),
                    status: "unhealthy".into(),
                },
            ]
            .map(|down| down_text(name, &down, &hint))
        })
        .collect();
    require_enumerated(
        texts.len(),
        40,
        "down texts",
        "every entry gives one per Down cause",
    );
    let unmarked: Vec<&String> = texts
        .iter()
        .zip(ENTRIES.iter().flat_map(|(_, service)| [service; 5]))
        .filter(|(text, service)| !text.starts_with(&format!("{DOWN_MARK} {service}: ")))
        .map(|(text, _)| text)
        .collect();
    assert!(
        unmarked.is_empty(),
        "down texts with no mark:\n{unmarked:#?}"
    );
    let verdicts = gate_verdicts(&texts);
    let missed: Vec<&String> = texts
        .iter()
        .zip(&verdicts)
        .filter(|(_, verdict)| verdict.as_str() != "DOWN")
        .map(|(text, _)| text)
        .collect();
    assert_eq!(verdicts.len(), texts.len(), "one verdict per text");
    assert!(
        missed.is_empty(),
        "the gate (dev/release_oracle/stand_health.py) no longer reads these down texts as STAND-DOWN, so a down stand would grade FAIL:\n{missed:#?}"
    );
}

/// A declaration lists the cell and the services it named, in order.
#[test]
fn a_declaration_lists_its_cell_and_services() {
    let line = list_line("module::cell", &<(Mysql, MysqlCdc)>::entries());
    assert_eq!(line, format!("{LIST_MARK} module::cell mysql,mysql-cdc"));
}

/// A second line names each server the cell holds alone or in turn, and there is none when it queues for nothing.
#[test]
fn a_declaration_lists_the_servers_its_cell_queues_for() {
    let queued = <(Mysql, (InTurn<MysqlCdc>, Alone<Toxiproxy>))>::scopes();
    assert_eq!(
        queue_line("module::cell", &queued),
        Some(format!("{QUEUE_MARK} module::cell mysql-cdc,toxiproxy"))
    );
    assert_eq!(
        queue_line("module::cell", &<(Mysql, MysqlCdc)>::scopes()),
        None
    );
}

/// SQL Server and Oracle streams are taken in turn, the others beside each other.
#[test]
fn a_stream_is_taken_in_the_scope_its_engine_needs() {
    let in_turn: Vec<SourceType> = SourceType::ALL
        .iter()
        .copied()
        .filter(|e| stream_scope(*e) == Scope::InTurn)
        .collect();
    assert_eq!(in_turn, [SourceType::Mssql, SourceType::Oracle]);
}

/// List mode is honoured only where nextest runs one test per process; libtest gets a refusal that fails the cell.
#[test]
fn list_mode_is_refused_outside_nextest() {
    assert!(under_nextest(Some("1")));
    assert!(!under_nextest(None));
    assert!(!under_nextest(Some("0")));
    assert!(list_refusal().contains("nextest"));
}

/// The variable's value is a listing, a check of the services it names, or a run.
#[test]
fn the_variable_asks_for_a_list_a_check_or_a_run() {
    assert_eq!(asked(Some("list")), Asked::List);
    assert_eq!(
        asked(Some("check:mysql,mongo")),
        Asked::Check(vec!["mysql", "mongo"])
    );
    assert_eq!(asked(Some("check:")), Asked::Check(Vec::new()));
    for other in [None, Some(""), Some("1"), Some("LIST"), Some("check")] {
        assert_eq!(asked(other), Asked::Run, "{other:?}");
    }
}

/// The child of `check_mode_answers_for_each_named_service`, which declares PostgreSQL and must end before it goes on.
const CHECK_CHILD: &str = "RIVET_TEST_STAND_CHECK_CHILD";

/// Check mode probes the services the variable names, not the cell's own: DOWN behind the mark for a server no local container publishes, a closed port and an unknown name; the live stand holds the UP answer.
#[test]
fn check_mode_answers_for_each_named_service() {
    if std::env::var_os(CHECK_CHILD).is_some() {
        needs::<Postgres>();
        println!("the cell went on");
        return;
    }
    let version = stand()
        .entry("mysql")
        .expect("the mysql entry")
        .version()
        .expect("its image names a version");
    let up = fake_server(mysql_greeting(&version.to_string()));
    let test = module_path!()
        .split_once("::")
        .map_or_else(String::new, |(_, module)| {
            format!("{module}::check_mode_answers_for_each_named_service")
        });
    let out = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(CHECK_CHILD, "1")
        .env(NEXTEST_VAR, "1")
        .env(LIST_VAR, "check:mysql,mysql-cdc,no-such-entry")
        .env("RIVET_MYSQL_PORT", up.to_string())
        .env("RIVET_MYSQL_CDC_PORT", CLOSED_PORT.to_string())
        .output()
        .expect("run the declaration in a child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    println!("{stdout}");
    assert!(
        out.status.success(),
        "a check ends the cell green: {stdout}"
    );
    assert!(!stdout.contains("the cell went on"), "{stdout}");
    let answers: Vec<&str> = stdout
        .lines()
        .filter_map(|l| l.find("RIVET-STAND-").map(|at| &l[at..]))
        .collect();
    assert_eq!(answers.len(), 3, "one answer per named service: {stdout}");
    assert_eq!(answer_line("mysql", None), format!("{UP_MARK} mysql"));
    assert!(
        answers[0].starts_with(&format!("{DOWN_MARK} mysql: "))
            && answers[0].contains("its stand lock would not reach the server"),
        "a server that answers and no local container publishes is DOWN: {}",
        answers[0]
    );
    assert!(
        answers[1].starts_with(&format!("{DOWN_MARK} mysql-cdc: "))
            && answers[1].contains("up -d mysql-cdc"),
        "a closed port is DOWN with its start hint: {}",
        answers[1]
    );
    assert!(
        answers[2].starts_with(&format!("{DOWN_MARK} no-such-entry: ")),
        "an unknown name is DOWN with the registry's refusal: {}",
        answers[2]
    );
}

/// The engine a body takes as a value names its primary source entry, under the marker's own name.
#[test]
fn an_engine_value_names_the_marker_of_its_primary_source() {
    for engine in rivet::config::SourceType::ALL {
        let (name, service) = source_entry(engine);
        let entry = stand().primary_source(engine).expect("a primary source");
        assert_eq!(entry.service, service, "{engine:?}");
        assert!(ENTRIES.contains(&(name, service)), "{engine:?}: {name}");
    }
}

/// The engine a stream body takes as a value names its cdc source entry, under the marker's own name; an engine without one names its primary source.
#[test]
fn an_engine_value_names_the_marker_of_its_stream_source() {
    for engine in rivet::config::SourceType::ALL {
        let (name, service) = stream_entry(engine);
        let entry = stand().stream_source(engine).expect("a stream source");
        let sources = stand()
            .entries()
            .iter()
            .filter(|e| e.source && e.role == Role::Cdc && e.subject == Subject::Engine(engine));
        assert_eq!(entry.service, service, "{engine:?}");
        assert!(ENTRIES.contains(&(name, service)), "{engine:?}: {name}");
        assert_eq!(
            entry.role == Role::Cdc,
            sources.count() > 0,
            "{engine:?}: {service} is not a cdc source though the stand holds one"
        );
    }
}
