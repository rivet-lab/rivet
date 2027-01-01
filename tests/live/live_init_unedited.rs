//! What `rivet init` wrote, run with no edit on every engine: on another address of the source, from another directory, and over a source that is not ready for capture.

use crate::common::need::*;
use crate::common::*;
use crate::live_cdc_axis::delivered;
use crate::live_init_delta::{scaffolded_path, scaffolded_slot};
use crate::live_operator_contract::{each_missing_log_right, log_right_entry};
use rivet::config::dial::REMOTE_TLS;
use rivet::config::{Config, ExportMode, SourceType};
use rivet::pipeline::cdc_admission::{Stream, first_opens, refuse_a_first_open};
use rivet::pipeline::sessions::RunSessions;
use std::path::Path;
use std::process::Output;

/// What init says over a config its run refuses.
const WARNED: &str = "`rivet run` refuses this config";

/// What `out` said on stderr.
fn said(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The text and the code of the refusal `out` ended with.
fn refusal(out: &Output) -> (String, String) {
    let err = said(out);
    assert!(!out.status.success(), "must be refused: {err}");
    let line = err.lines().rfind(|l| l.starts_with("Error: ["));
    let (code, text) = line
        .and_then(|l| l.trim_start_matches("Error: [").split_once("] "))
        .unwrap_or_else(|| panic!("no coded error: {err}"));
    (text.to_string(), code.to_string())
}

/// `yaml` with its wrapped comment lines joined.
fn unwrapped(yaml: &str) -> String {
    yaml.replace("\n  # ", " ")
}

/// The slot the scaffold `yaml` names, dropped with the cell, where its engine has one.
fn slot_of(yaml: &str) -> Option<Slot> {
    yaml.contains("slot:")
        .then(|| Slot::new(scaffolded_slot(yaml)))
}

/// The baseline the stream of the scaffold `yaml` in `dir` delivered.
fn baseline(kind: SourceType, dir: &Path, yaml: &str) -> Vec<i64> {
    delivered(kind, &scaffolded_path(dir, yaml).join("snapshot"))
}

/// A CDC scaffold made over loopback holds the sentence its run against a remote host is refused with; one made on that host with `--tls` runs there as written.
pub(crate) fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
    kind: SourceType,
) {
    needs_stream::<()>(kind);
    let scn = CdcScenario::seeded(kind, "init_host", 2, &|rig, _| rig);
    let near = scn.rig.cdc_source_url().to_string();
    let far = beyond_loopback(&near);
    let table = ["--mode", "cdc", "--table", scn.rig.cdc_table()];

    let over_loopback = InitConfig::generate(&near, &table);
    let yaml = over_loopback.yaml();
    let init = said(&over_loopback.init);
    assert!(!init.contains(WARNED), "{kind:?}: {init}");
    assert!(unwrapped(&yaml).contains(REMOTE_TLS), "{kind:?}:\n{yaml}");
    let (text, code) = refusal(&over_loopback.at(&far).cli(&["run"]));
    assert_eq!(code, "RIVET_CONFIG_SOURCE_TLS_REQUIRED", "{kind:?}");
    assert!(text.contains(REMOTE_TLS), "{kind:?}: {text}");

    let undeclared = InitConfig::generate(&far, &table);
    let (_, code) = refusal(&undeclared.init);
    assert_eq!(code, "RIVET_CONFIG_SOURCE_TLS_REQUIRED", "{kind:?}");

    let declared = [&table[..], &["--tls", "disable"]].concat();
    let on_the_host = InitConfig::generate(&far, &declared);
    let yaml = on_the_host.yaml();
    let _slot = slot_of(&yaml);
    assert!(!unwrapped(&yaml).contains(REMOTE_TLS), "{kind:?}:\n{yaml}");
    let ran = on_the_host.cli(&["run"]);
    assert!(ran.status.success(), "{kind:?}: {}", said(&ran));
    assert_eq!(baseline(kind, on_the_host.dir(), &yaml), [1, 2], "{kind:?}");
}

/// A scaffold `-o` puts in another directory names the `--source-file` init read, so it runs from either directory.
pub(crate) fn a_scaffold_in_another_directory_finds_the_file_init_read(kind: SourceType) {
    needs_stream::<()>(kind);
    let scn = CdcScenario::seeded(kind, "init_dir", 2, &|rig, _| rig);
    let dir = tempfile::tempdir().expect("a working directory");
    let conf = dir.path().join("conf");
    std::fs::create_dir(&conf).expect("the config's directory");
    std::fs::write(dir.path().join("source.url"), scn.rig.cdc_source_url()).expect("the URL file");
    let init = ["init", "--source-file", "source.url", "--mode", "cdc"];
    let rest = ["--table", scn.rig.cdc_table(), "-o", "conf/rivet.yaml"];
    let out = run_rivet_in_dir(dir.path(), &[&init[..], &rest].concat(), &[]);
    assert!(out.status.success(), "{kind:?}: {}", said(&out));
    let yaml = std::fs::read_to_string(conf.join("rivet.yaml")).expect("the scaffold");
    let _slot = slot_of(&yaml);
    for (cwd, config) in [(dir.path(), "conf/rivet.yaml"), (&conf, "rivet.yaml")] {
        let ran = run_rivet_in_dir(cwd, &["run", "-c", config], &[]);
        assert!(ran.status.success(), "{kind:?} {config}: {}", said(&ran));
    }
    assert_eq!(baseline(kind, &conf, &yaml), [1, 2], "{kind:?}");
}

/// A table of `kind`'s batch source, where no stream can read it: the URL, the name `--table` takes and its guard.
fn unready(kind: SourceType) -> (String, String, Box<dyn std::any::Any>) {
    match LiveSource::of(kind) {
        LiveSource::Sql(engine) => {
            let (table, guard) = engine.table("init_unready");
            let named = engine.rig(&table).cdc_table().to_string();
            (engine.url().to_string(), named, guard)
        }
        LiveSource::Mongo => {
            let db = unique_name("init_unready");
            let url = mongo_url(kind, &db);
            let source = MongoTest::connect_url(&url, &db);
            source.seed_int_id("t", 2);
            let name = "t".to_string();
            let guard = MongoCollection {
                db: source,
                name: name.clone(),
            };
            (url, name, Box::new(guard))
        }
    }
}

/// `cfg` runs as written, on slots dropped with the call.
fn runs_as_written(case: &str, cfg: &InitConfig) {
    let yaml = cfg.yaml();
    let slots = yaml
        .lines()
        .filter_map(|l| l.trim().strip_prefix("slot: "))
        .filter_map(|l| l.split_whitespace().next());
    let _slots: Vec<_> = slots.map(|s| Slot::new(s.to_string())).collect();
    let ran = cfg.cli(&["run"]);
    assert!(ran.status.success(), "{case}: {}", said(&ran));
}

/// The run of `cfg` is refused over `table`, in words that hold `why`.
fn run_is_refused_over(table: &str, why: &str, cfg: &InitConfig) {
    let ran = cfg.cli(&["run"]);
    let told = said(&ran);
    assert!(!ran.status.success(), "{table}: {told}");
    assert!(
        told.contains(table) && told.contains(why),
        "{table}: {told}"
    );
}

/// The refusal of `cfg`'s run is what init said when it wrote it.
fn said_what_the_run_refuses(case: &str, cfg: &InitConfig) {
    cfg.yaml();
    let (text, code) = refusal(&cfg.cli(&["run"]));
    let init = said(&cfg.init);
    assert!(init.contains(WARNED), "{case}: {init}");
    assert!(!init.contains("plaintext password"), "{case}: {init}");
    if code == "RIVET_SOURCE_CDC_PREREQUISITE" {
        let of_any_session = text.split(" lsid: ").next().unwrap_or(&text);
        assert!(
            init.contains(of_any_session),
            "{case}: {text}\ninit: {init}"
        );
    } else {
        assert_eq!(code, "RIVET_SOURCE_QUERY_FAILED", "{case}: {text}");
    }
}

/// A CDC init over a source its run refuses says so, in the words of the run's prerequisite refusal, and still writes the config.
pub(crate) fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses(kind: SourceType) {
    needs_source::<()>(kind);
    let (url, table, _source) = unready(kind);
    let cfg = InitConfig::generate(&url, &["--mode", "cdc", "--table", &table]);
    said_what_the_run_refuses(&format!("{kind:?}"), &cfg);
}

/// A CDC init under a login that lacks a right to read the change log says what its run refuses, and says nothing once the right is granted.
pub(crate) fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(kind: SourceType) {
    needs_scoped::<()>(&[log_right_entry(kind)]);
    each_missing_log_right(kind, &mut |right, rig, grant| {
        let args = ["--mode", "cdc", "--table", rig.cdc_table()];
        let init = || InitConfig::generate(rig.cdc_source_url(), &args);
        said_what_the_run_refuses(&format!("{kind:?} without {right}"), &init());
        grant();
        let granted = init();
        granted.yaml();
        let init = said(&granted.init);
        assert!(!init.contains(WARNED), "{kind:?} with {right}: {init}");
    });
}

/// The requests and connections the source gets while init asks whether the first `of` streams of `config` may open, and what it refuses.
fn asked_of_the_source(config: &Config, of: usize, url: &str) -> ((usize, usize), Option<String>) {
    let mut config = config.clone();
    config.exports.truncate(of);
    let (forward, url) = respelled_source(url);
    let assembly = rivet::targets::ASSEMBLY;
    let sessions = RunSessions::of_questions(assembly);
    let first = config.exports.first().expect("a stream");
    let stream = Stream::alone(assembly, &config, first, "rivet.yaml");
    let stream = stream.over(&sessions).at(&url);
    let refused = (first_opens(stream).expect("streams").iter())
        .find_map(|export| refuse_a_first_open(Stream { export, ..stream }).err());
    let cost = (forward.requests(), forward.accepted());
    (cost, refused.map(|e| format!("{e:#}")))
}

/// What init asks the source of a CDC config is asked once for all its streams: three more of them add no connection and less than a request each, and the last one is still refused when its table is gone. The run of each scaffold agrees.
pub(crate) fn a_cdc_init_asks_its_source_once_for_all_streams(kind: SourceType) {
    needs_stream::<()>(kind);
    let streams: Vec<_> = (0..5)
        .map(|_| CdcScenario::seeded(kind, "init_once", 1, &|rig, _| rig))
        .collect();
    let url = streams[0].rig.cdc_source_url();
    let here: Vec<_> = (streams.iter())
        .filter(|s| s.rig.cdc_source_url() == url)
        .collect();
    let scaffolds: Vec<_> = (here.iter())
        .map(|s| InitConfig::generate(url, &["--mode", "cdc", "--table", s.rig.cdc_table()]))
        .collect();
    let configs: Vec<Config> = (scaffolds.iter().cycle().take(5))
        .map(|s| Config::from_yaml(&s.yaml()).expect("the scaffold"))
        .collect();
    let mut all = configs[0].clone();
    all.exports = configs.into_iter().flat_map(|c| c.exports).collect();
    all.exports.retain(|e| e.mode == ExportMode::Cdc);
    assert_eq!(all.exports.len(), 5, "{kind:?}");

    let (few, refused) = asked_of_the_source(&all, 2, url);
    assert_eq!(refused, None, "{kind:?}");
    let (many, refused) = asked_of_the_source(&all, 5, url);
    assert_eq!(refused, None, "{kind:?}");
    assert!(
        many.0 < few.0 + 3 && many.1 <= few.1,
        "{kind:?}: (requests, connections) over two streams {few:?}, over five {many:?}"
    );

    let last = all.exports.last_mut().expect("a stream");
    let gone = last
        .table
        .iter_mut()
        .chain(last.tables.iter_mut().flatten());
    gone.for_each(|table| table.push_str("_gone"));
    let (_, refused) = asked_of_the_source(&all, 5, url);
    let named = refused.as_ref().is_some_and(|e| e.contains("_gone"));
    assert!(named, "{kind:?}: {refused:?}");

    for scaffold in &scaffolds {
        runs_as_written(&format!("{kind:?}"), scaffold);
    }
    let (scaffold, table) = (&scaffolds[0], &here[0].table);
    let gone = format!("{table}_gone");
    let yaml = scaffold.yaml().replace(table.as_str(), &gone);
    std::fs::write(scaffold.dir().join("rivet.yaml"), yaml).expect("the edited scaffold");
    run_is_refused_over(&gone, "", scaffold);
}

/// Of several streams over whole capture instances, the one whose instance lacks a column, keeps text in another codepage or is gone is told, as its run is refused.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_schema_wide_cdc_init_tells_the_one_stream_whose_capture_is_short() {
    let _stand = needs::<MssqlCdc>();
    enable_cdc_db();
    let made = |columns: &str| {
        let columns = format!("id INT PRIMARY KEY, {columns}");
        CdcScenario::mssql_with("init_short", &columns, |rig, _| rig)
    };
    let asked = |others: &[&CdcScenario]| {
        let mut args = vec!["--mode", "cdc", "--schema", "dbo", "--include"];
        args.extend(others.iter().map(|t| t.table.as_str()));
        let cfg = InitConfig::generate(mssql_cdc_url(), &args);
        cfg.yaml();
        (said(&cfg.init), cfg)
    };
    let whole = [made("v INT"), made("v INT, d AS v * 2")];
    let (told, cfg) = asked(&[&whole[0], &whole[1]]);
    assert!(!told.contains(WARNED), "{told}");
    runs_as_written("whole instances", &cfg);
    let grown = made("v INT");
    mssql_cdc_exec(&format!("ALTER TABLE dbo.{} ADD w INT", grown.table));
    let foreign = made("v VARCHAR(9) COLLATE Cyrillic_General_CI_AS");
    for (short, why) in [(grown, "do not carry every column"), (foreign, "codepage")] {
        let (told, cfg) = asked(&[&whole[0], &whole[1], &short]);
        assert!(told.contains(WARNED) && told.contains(why), "{told}");
        assert!(told.contains(&short.table), "{told}");
        run_is_refused_over(&short.table, why, &cfg);
    }
}

/// A table PostgreSQL does not publish whole, which a stream reads through the other plugin, does not hide from init that the table beside it has no key to publish, which its run is refused for.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_schema_wide_cdc_init_tells_a_keyless_table_beside_one_that_is_not_published() {
    let _stand = needs::<PostgresCdc>();
    let db = CdcDb::new("init_beside");
    db.connect()
        .batch_execute(&SqlEngine::Pg.create_schema_sql("side"))
        .expect("a schema whose streams have a slot each");
    let named = |label: &str| format!("side.{}", unique_name(label).to_lowercase());
    let (keyless, generated) = (named("init_keyless"), named("init_a_generated"));
    let columns = "id int PRIMARY KEY, twice int GENERATED ALWAYS AS (id * 2) STORED";
    let _generated = pg_table_on(db.url(), &generated, columns);
    let init = || InitConfig::generate(db.url(), &["--schema", "side", "--mode", "cdc"]);
    let alone = init();
    alone.yaml();
    let told = said(&alone.init);
    assert!(!told.contains(WARNED), "{told}");
    runs_as_written("not published whole", &alone);
    let _keyless = pg_table_on(db.url(), &keyless, "id int");
    let beside = init();
    beside.yaml();
    let told = said(&beside.init);
    assert!(told.contains(WARNED) && told.contains(&keyless), "{told}");
    run_is_refused_over(&keyless, "", &beside);
}

/// A schema-wide CDC init whose streams each have a slot of their own is refused for both tables while neither is published, and init is silent once each has its own publication, as the run is.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_schema_wide_cdc_init_asks_about_each_stream_by_its_own_slot() {
    let _stand = needs::<PostgresCdc>();
    let role = PgRole::on(postgres_cdc_url(), "init_streams", "REPLICATION");
    let db = CdcDb::new("init_streams");
    let tables = ["a", "b"].map(|t| unique_name(&format!("init_{t}")).to_lowercase());
    let mut c = db.connect();
    c.batch_execute(&SqlEngine::Pg.create_schema_sql("side"))
        .expect("a schema that is not the default");
    let made = |t: &String| pg_table_on(db.url(), &format!("side.{t}"), "id int PRIMARY KEY");
    let _made = tables.each_ref().map(made);
    c.batch_execute(&format!(
        "GRANT USAGE ON SCHEMA side TO {0}; GRANT SELECT ON ALL TABLES IN SCHEMA side TO {0}",
        role.name
    ))
    .expect("a login that may read both");
    let url = role.url(db.url());
    let init = || InitConfig::generate(&url, &["--schema", "side", "--mode", "cdc"]);

    let unpublished = init();
    let yaml = unpublished.yaml();
    let told = said(&unpublished.init);
    let named = tables.iter().all(|t| told.contains(t.as_str()));
    assert!(told.contains(WARNED) && named, "{told}");

    let slots: Vec<_> = yaml
        .lines()
        .filter_map(|l| l.trim().strip_prefix("slot: "))
        .filter_map(|l| l.split_whitespace().next())
        .collect();
    assert_eq!(slots.len(), 2, "{yaml}");
    let _slots: Vec<_> = slots.iter().map(|s| Slot::new(s.to_string())).collect();
    for (slot, table) in slots.iter().zip(&tables) {
        let publish = format!("CREATE PUBLICATION {slot} FOR TABLE ONLY side.{table}");
        c.batch_execute(&publish).expect("a publication per stream");
    }
    let published = init();
    published.yaml();
    let told = said(&published.init);
    assert!(!told.contains(WARNED), "{told}");
    let ran = published.cli(&["run"]);
    assert!(ran.status.success(), "{}", said(&ran));
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
        SourceType::Postgres,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
        SourceType::Mysql,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
        SourceType::Mssql,
    )
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
        SourceType::Oracle,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_scaffold_runs_on_the_host_it_was_made_for_and_names_what_another_host_needs(
        SourceType::Mongo,
    )
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_scaffold_in_another_directory_finds_the_file_init_read_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_scaffold_in_another_directory_finds_the_file_init_read(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_scaffold_in_another_directory_finds_the_file_init_read_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_scaffold_in_another_directory_finds_the_file_init_read(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_scaffold_in_another_directory_finds_the_file_init_read_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_scaffold_in_another_directory_finds_the_file_init_read(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_scaffold_in_another_directory_finds_the_file_init_read_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_scaffold_in_another_directory_finds_the_file_init_read(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_scaffold_in_another_directory_finds_the_file_init_read_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_scaffold_in_another_directory_finds_the_file_init_read(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_init_over_an_unready_source_says_what_the_run_refuses(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_init_over_an_unready_source_says_what_the_run_refuses(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_init_over_an_unready_source_says_what_the_run_refuses(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_init_over_an_unready_source_says_what_the_run_refuses(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_over_an_unready_source_says_what_the_run_refuses_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_init_over_an_unready_source_says_what_the_run_refuses(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_asks_its_source_once_for_all_streams_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_init_asks_its_source_once_for_all_streams(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_asks_its_source_once_for_all_streams_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_init_asks_its_source_once_for_all_streams(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_asks_its_source_once_for_all_streams_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_init_asks_its_source_once_for_all_streams(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_asks_its_source_once_for_all_streams_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_init_asks_its_source_once_for_all_streams(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_asks_its_source_once_for_all_streams_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_init_asks_its_source_once_for_all_streams(SourceType::Mongo)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    a_cdc_init_without_a_right_to_the_log_says_so_until_it_is_granted(SourceType::Mongo)
}

// @generated end
