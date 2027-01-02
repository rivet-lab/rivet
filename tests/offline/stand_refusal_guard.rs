//! The stand reader refuses a compose file or an `x-stand` entry it does not understand, each by its own typed error.

use crate::stand::{self, Lookup, Source, Stand, StandError as E, TemplateFault as F};

const GOOD: &str = "x-stand:\n  project: rivet\n  services:\n    pg:\n      role: batch\n      engine: postgres\n      dsn: \"postgresql://rivet@{addr}/rivet\"\n      seed: {files: [seeds/postgres.sql], read_back: rows}\nservices:\n  pg:\n    image: x\n    restart: unless-stopped\n    healthcheck: {test: [CMD, \"true\"]}\n    ports: [\"127.0.0.1:${RIVET_PG_PORT:-5432}:5432\"]\n";

type Expect = Box<dyn Fn(&E) -> bool>;

fn parse(text: &str) -> Result<Stand, E> {
    Stand::parse(&[("fixture.yaml", text)])
}

fn with(from: &str, to: &str) -> String {
    assert!(GOOD.contains(from), "fixture has no `{from}`");
    GOOD.replace(from, to)
}

fn add(line: &str) -> String {
    with(
        "      role: batch\n",
        &format!("      role: batch\n      {line}\n"),
    )
}

fn is(check: fn(&E) -> bool) -> Expect {
    Box::new(check)
}

fn bad(key: &'static str) -> Expect {
    Box::new(move |e| matches!(e, E::BadValue { key: k, .. } if k == key))
}

fn refused(cases: Vec<(&str, String, Expect)>) {
    for (name, text, want) in cases {
        match parse(&text) {
            Ok(_) => panic!("{name}: accepted"),
            Err(e) => assert!(want(&e), "{name}: refused with the wrong error: {e:?}"),
        }
    }
}

#[test]
fn the_good_fixture_parses_and_reads_its_variable_default() {
    let stand = parse(GOOD).expect("the good fixture parses");
    let entry = stand.entry("pg").expect("entry");
    assert_eq!(
        entry.compose_url().as_deref(),
        Some("postgresql://rivet@127.0.0.1:5432/rivet")
    );
    assert_eq!(
        entry
            .primary
            .as_ref()
            .and_then(|p| p.host_port_var.as_deref()),
        Some("RIVET_PG_PORT")
    );
}

#[test]
fn a_source_flag_and_a_known_profile_are_read() {
    let text =
        add("source: true").replace("    image: x\n", "    image: x\n    profiles: [\"pool\"]\n");
    let stand = parse(&text).expect("a source on a known profile parses");
    let entry = stand.entry("pg").expect("entry");
    assert!(entry.source);
    assert_eq!(entry.profile, "pool");
    assert!(
        !parse(GOOD)
            .expect("good")
            .entry("pg")
            .expect("entry")
            .source
    );
}

#[test]
fn a_value_of_the_wrong_type_or_shape_is_refused_by_its_key() {
    refused(vec![
        ("gate null", add("gate: ~"), bad("gate")),
        ("gate with a space", add("gate: \"Has Space\""), bad("gate")),
        ("gate a number", add("gate: 5"), bad("gate")),
        ("port a float", add("port: 5432.0"), bad("port")),
        ("port negative", add("port: -1"), bad("port")),
        ("port a string", add("port: \"5432\""), bad("port")),
        ("port zero", add("port: 0"), bad("port")),
        ("port above u16", add("port: 70000"), bad("port")),
        ("stacks a string", add("stacks: lean"), bad("stacks")),
        ("stacks empty", add("stacks: []"), bad("stacks")),
        ("stacks unknown", add("stacks: [bogus]"), bad("stacks")),
        (
            "stacks repeated",
            add("stacks: [lean, lean]"),
            bad("stacks"),
        ),
        ("stacks a number", add("stacks: [7]"), bad("stacks")),
        (
            "port_env lowercase",
            add("port_env: mongo_port"),
            bad("port_env"),
        ),
        (
            "port_env with a dash",
            add("port_env: A-B"),
            bad("port_env"),
        ),
        ("port_env a number", add("port_env: 5"), bad("port_env")),
        ("url_env lowercase", add("url_env: ch_url"), bad("url_env")),
        ("url_env a number", add("url_env: 5"), bad("url_env")),
    ]);
}

#[test]
fn text_keys_and_flags_refuse_what_is_not_theirs() {
    refused(vec![
        ("seed_sql null", add("seed_sql: ~"), bad("seed_sql")),
        ("seed_sql empty", add("seed_sql: \"\""), bad("seed_sql")),
        ("primary false", add("primary: false"), bad("primary")),
        ("primary a string", add("primary: \"yes\""), bad("primary")),
        ("source false", add("source: false"), bad("source")),
        ("source a string", add("source: \"yes\""), bad("source")),
        ("source null", add("source: ~"), bad("source")),
        (
            "unknown profile",
            with(
                "    image: x\n",
                "    image: x\n    profiles: [\"bogus-never-started\"]\n",
            ),
            bad("profiles"),
        ),
        (
            "unknown second profile",
            with(
                "    image: x\n",
                "    image: x\n    profiles: [\"pool\", \"bogus\"]\n",
            ),
            bad("profiles"),
        ),
        ("half uppercase", add("half: Devbox"), bad("half")),
        (
            "unknown engine",
            with("engine: postgres", "engine: db2"),
            bad("engine"),
        ),
        (
            "unknown role",
            with("role: batch", "role: bogus"),
            bad("role"),
        ),
        ("two subjects", add("warehouse: clickhouse"), bad("engine")),
        ("live not a map", add("live: [Pg]"), bad("live")),
        (
            "live variant lowercase",
            add("live: {pg: 5432}"),
            bad("live"),
        ),
        (
            "entry not a map",
            with(
                "    pg:\n      role: batch\n      engine: postgres\n      dsn: \"postgresql://rivet@{addr}/rivet\"\n      seed: {files: [seeds/postgres.sql], read_back: rows}\n",
                "    pg: batch\n",
            ),
            is(|e| matches!(e, E::BadValue { key, .. } if key == "(entry)")),
        ),
    ]);
}

#[test]
fn a_service_that_extends_another_is_refused_not_read_half() {
    let extends: fn(&E) -> bool = |e| matches!(e, E::Extends { service } if service == "pg");
    refused(vec![
        (
            "extends a service",
            with(
                "    image: x\n",
                "    image: x\n    extends: {service: base}\n",
            ),
            is(extends),
        ),
        (
            "extends a file",
            with(
                "    image: x\n",
                "    extends:\n      file: other.yaml\n      service: base\n",
            ),
            is(extends),
        ),
    ]);
}

#[test]
fn a_top_level_include_is_refused_not_ignored() {
    let include: fn(&E) -> bool = |e| matches!(e, E::Include { file } if file == "fixture.yaml");
    refused(vec![
        (
            "include a file",
            format!("include:\n  - other.yaml\n{GOOD}"),
            is(include),
        ),
        (
            "include a mapping",
            format!("include:\n  - path: other.yaml\n{GOOD}"),
            is(include),
        ),
        (
            "include through a merge",
            format!("x-inc: &inc\n  include: [other.yaml]\n<<: *inc\n{GOOD}"),
            is(include),
        ),
    ]);
}

#[test]
fn an_unknown_uppercase_or_non_string_key_is_refused_not_ignored() {
    let unknown: fn(&E) -> bool = |e| matches!(e, E::UnknownKey { service, .. } if service == "pg");
    refused(vec![
        ("unknown key", add("colour: red"), is(unknown)),
        ("uppercase key", add("Role: batch"), is(unknown)),
        ("non-string key", add("5: batch"), is(unknown)),
        (
            "unknown top key",
            with("  project: rivet\n", "  project: rivet\n  extra: 1\n"),
            is(|e| matches!(e, E::UnknownKey { service, .. } if service == "x-stand")),
        ),
    ]);
}

#[test]
fn a_missing_block_part_is_refused_by_its_error() {
    refused(vec![
        (
            "missing role",
            with("      role: batch\n", ""),
            is(|e| matches!(e, E::MissingKey { key, .. } if key == "role")),
        ),
        (
            "missing services",
            "x-stand:\n  project: rivet\nservices:\n  pg:\n    image: x\n    restart: unless-stopped\n    healthcheck: {test: [CMD, \"true\"]}\n".to_string(),
            is(|e| matches!(e, E::MissingKey { key, .. } if key == "services")),
        ),
        (
            "missing project",
            with("  project: rivet\n", ""),
            is(|e| matches!(e, E::NoProject { .. })),
        ),
        (
            "project not a token",
            with("project: rivet", "project: Bad Name"),
            is(|e| matches!(e, E::NoProject { .. })),
        ),
        (
            "names a service the file lacks",
            with("    pg:\n      role", "    ghost:\n      role"),
            is(|e| matches!(e, E::UnknownService { service, .. } if service == "ghost")),
        ),
        (
            "unreadable yaml",
            "services: [".to_string(),
            is(|e| matches!(e, E::Yaml { .. })),
        ),
    ]);
}

#[test]
fn a_role_serves_one_kind_of_subject_and_the_dsn_speaks_the_subject_scheme() {
    let role_subject: fn(&E) -> bool = |e| matches!(e, E::RoleSubject { .. });
    let scheme: fn(&E) -> bool = |e| matches!(e, E::SchemeMismatch { .. });
    let http = "      dsn: \"http://{addr}\"\n";
    let store = |subject: &str, dsn: &str| {
        with(
            "      role: batch\n      engine: postgres\n      dsn: \"postgresql://rivet@{addr}/rivet\"\n",
            &format!("      role: store\n      {subject}\n{dsn}"),
        )
    };
    refused(vec![
        (
            "store serving an engine",
            with("role: batch", "role: store"),
            is(role_subject),
        ),
        (
            "warehouse serving an engine",
            with("role: batch", "role: warehouse"),
            is(role_subject),
        ),
        (
            "proxy serving an engine",
            with("role: batch", "role: proxy"),
            is(role_subject),
        ),
        (
            "batch serving a destination",
            with("engine: postgres", "destination: s3"),
            is(role_subject),
        ),
        (
            "store serving a warehouse",
            store("warehouse: clickhouse", http),
            is(role_subject),
        ),
        (
            "engine with a foreign scheme",
            with("postgresql://", "mysql://"),
            is(scheme),
        ),
        (
            "destination with a mysql dsn",
            store("destination: s3", "      dsn: \"mysql://{addr}\"\n"),
            is(scheme),
        ),
        (
            "destination with an https dsn",
            store("destination: s3", "      dsn: \"https://{addr}\"\n"),
            is(scheme),
        ),
        (
            "infra with a dsn",
            with("role: batch\n      engine: postgres", "role: validator"),
            is(scheme),
        ),
        (
            "infra-pooler serving an engine",
            with("role: batch", "role: infra-pooler"),
            is(role_subject),
        ),
    ]);
}

#[test]
fn a_dsn_holds_exactly_one_addr_and_a_port_to_fill_it() {
    let port: fn(&E) -> bool = |e| matches!(e, E::Port { .. });
    let many = "ports: [\"127.0.0.1:${RIVET_PG_PORT:-5432}:5432\", \"127.0.0.1:${RIVET_PG_B_PORT:-5433}:5433\"]";
    let one = "ports: [\"127.0.0.1:${RIVET_PG_PORT:-5432}:5432\"]";
    refused(vec![
        (
            "a hand port in the dsn",
            with("@{addr}/rivet", "@127.0.0.1:5432/rivet"),
            is(|e| matches!(e, E::Addr { count: 0, .. })),
        ),
        (
            "two addrs in the dsn",
            with("@{addr}/rivet", "@{addr}/{addr}"),
            is(|e| matches!(e, E::Addr { count: 2, .. })),
        ),
        (
            "a stray brace in the dsn",
            with("@{addr}/rivet", "@{addr}/{rivet}"),
            is(|e| matches!(e, E::BadValue { key, .. } if key == "dsn")),
        ),
        ("several ports, no `port`", with(one, many), is(port)),
        (
            "`port` names an unpublished port",
            add("port: 9999"),
            is(port),
        ),
        (
            "a dsn and no published port",
            with(&format!("    {one}\n"), ""),
            is(port),
        ),
        (
            "a host port that is not a number",
            with("5432}:5432", "abc}:5432"),
            is(port),
        ),
        (
            "a live port nothing publishes",
            add("live: {Pg: 5433}"),
            is(port),
        ),
    ]);
}

#[test]
fn a_variable_spelling_compose_accepts_but_this_reader_does_not_is_refused() {
    let tpl = |want: F| -> Expect {
        Box::new(move |e| {
            matches!(e, E::Template { fault, .. }
                if std::mem::discriminant(fault) == std::mem::discriminant(&want))
        })
    };
    let dsn = |spec: &str| {
        with(
            "postgresql://rivet@{addr}/rivet",
            &format!("postgresql://{spec}@{{addr}}/rivet"),
        )
    };
    refused(vec![
        ("bare $NAME", dsn("$HOME"), tpl(F::BareDollar)),
        ("escaped $$", dsn("a$$b"), tpl(F::BareDollar)),
        (
            "unterminated",
            with("@{addr}/rivet", "@{addr}/${X"),
            tpl(F::Unterminated),
        ),
        (
            "required-or-error form",
            dsn("${X:?m}"),
            tpl(F::BadOperator(String::new())),
        ),
        (
            "alternative form",
            dsn("${X:+m}"),
            tpl(F::BadOperator(String::new())),
        ),
        (
            "nested default",
            dsn("${X:-${Y}}"),
            tpl(F::Nested(String::new())),
        ),
        ("empty name", dsn("${}"), tpl(F::BadName(String::new()))),
        (
            "name starting with a digit",
            dsn("${1X}"),
            tpl(F::BadName(String::new())),
        ),
        (
            "unset without a default",
            dsn("${RIVET_NOT_SET_ANYWHERE}"),
            tpl(F::Unset(String::new())),
        ),
        (
            "variable-less bare dollar in a port",
            with("127.0.0.1:${RIVET_PG_PORT:-5432}:5432", "127.0.0.1:$P:5432"),
            tpl(F::BareDollar),
        ),
    ]);
}

#[test]
fn entries_that_collide_are_refused_across_the_stand() {
    let twice = Stand::parse(&[("a.yaml", GOOD), ("b.yaml", GOOD)]);
    assert!(matches!(twice, Err(E::Duplicate { .. })), "{twice:?}");
    let live = |name: &str, variant: &str| {
        format!(
            "x-stand:\n  project: rivet\n  services:\n    {name}:\n      role: batch\n      engine: postgres\n      dsn: \"postgresql://rivet@{{addr}}/rivet\"\n      seed: {{files: [seeds/postgres.sql], read_back: rows}}\n      live: {{{variant}: 5432}}\nservices:\n  {name}:\n    image: x\n    restart: unless-stopped\n    healthcheck: {{test: [CMD, \"true\"]}}\n    ports: [\"127.0.0.1:${{RIVET_{}_PORT:-5432}}:5432\"]\n",
            name.to_uppercase()
        )
    };
    let dup = Stand::parse(&[("a.yaml", &live("pa", "Pg")), ("b.yaml", &live("pb", "Pg"))]);
    assert!(matches!(dup, Err(E::DuplicateLive { .. })), "{dup:?}");
    let primary = |name: &str| {
        live(name, "Pg")
            .replace(
                "      role: batch\n",
                "      role: batch\n      primary: true\n",
            )
            .replace("live: {Pg: 5432}", &format!("live: {{V{name}: 5432}}"))
    };
    let both = Stand::parse(&[("a.yaml", &primary("pa")), ("b.yaml", &primary("pb"))]);
    assert!(matches!(both, Err(E::Primary { .. })), "{both:?}");
    let stream = |name: &str| {
        live(name, "Pg")
            .replace(
                "      role: batch\n",
                "      role: cdc\n      source: true\n      stream: true\n",
            )
            .replace("live: {Pg: 5432}", &format!("live: {{V{name}: 5432}}"))
    };
    let two = Stand::parse(&[("a.yaml", &stream("pa")), ("b.yaml", &stream("pb"))]);
    assert!(matches!(two, Err(E::Stream { .. })), "{two:?}");
    let gated = |name: &str| {
        live(name, "Pg").replace(
            "live: {Pg: 5432}",
            &format!("gate: proxysql\n      live: {{V{name}: 5432}}"),
        )
    };
    let relabelled = Stand::parse(&[("a.yaml", &gated("pa")), ("b.yaml", &gated("pb"))]);
    assert!(
        matches!(&relabelled, Err(E::DuplicateGate { gate, .. }) if gate == "proxysql"),
        "{relabelled:?}"
    );
    refused(vec![
        (
            "primary on a cdc entry",
            add("primary: true").replace("role: batch", "role: cdc"),
            is(|e| matches!(e, E::Primary { .. })),
        ),
        (
            "stream on a batch entry",
            add("source: true\n      stream: true"),
            is(|e| matches!(e, E::Stream { .. })),
        ),
        (
            "stream on a cdc entry that is no source",
            add("stream: true").replace("role: batch", "role: cdc"),
            is(|e| matches!(e, E::Stream { .. })),
        ),
        (
            "source on a store entry",
            add("source: true")
                .replace("role: batch", "role: store")
                .replace("engine: postgres", "destination: s3")
                .replace("postgresql://rivet@{addr}/rivet", "http://{addr}"),
            is(|e| matches!(e, E::Source { .. })),
        ),
    ]);
}

/// A stand of the good entry and a proxy whose entry holds `fronts`.
fn proxied(fronts: &str) -> String {
    GOOD.replace(
        "services:\n  pg:\n",
        &format!(
            "    proxy:\n      role: proxy\n      port: 8474\n      fronts: {fronts}\nservices:\n  proxy:\n    image: x\n    restart: unless-stopped\n    healthcheck: {{test: [CMD, \"true\"]}}\n    ports: [\"127.0.0.1:${{RIVET_PROXY_PORT:-8474}}:8474\", \"127.0.0.1:${{RIVET_FRONT_PORT:-15432}}:15432\"]\n  pg:\n"
        ),
    )
}

/// `fronts` names published ports of a proxy and services of the stand; anything else is refused.
#[test]
fn a_proxy_fronts_only_services_of_the_stand_on_ports_it_publishes() {
    let stand = parse(&proxied("{pg: 15432}")).expect("the good proxy parses");
    assert_eq!(stand.fronted_ports(), vec![(15432, 5432)]);
    refused(vec![
        (
            "fronts on an entry that is no proxy",
            add("fronts: {pg: 5432}"),
            bad("fronts"),
        ),
        ("fronts that is a list", proxied("[pg]"), bad("fronts")),
        (
            "a front port that is no number",
            proxied("{pg: many}"),
            bad("fronts"),
        ),
        (
            "a front port the proxy does not publish",
            proxied("{pg: 15433}"),
            is(|e| matches!(e, E::Port { .. })),
        ),
        (
            "a fronted service the stand does not hold",
            proxied("{mysql: 15432}"),
            is(|e| matches!(e, E::UnknownService { .. })),
        ),
    ]);
}

/// An engine entry that holds rows names its seed files and a read-back; one that holds none names no seed.
#[test]
fn an_entry_with_no_seed_or_no_read_back_is_refused() {
    let seed = |text: &str| {
        with(
            "      seed: {files: [seeds/postgres.sql], read_back: rows}\n",
            text,
        )
    };
    let files = "      seed: {files: [seeds/generated/postgres.sql], read_back: rows}\n";
    let stand = parse(&seed(files)).expect("an entry with seed files and a read-back parses");
    assert_eq!(
        stand.entry("pg").expect("entry").seed,
        stand::Seed::Files {
            files: vec!["seeds/generated/postgres.sql".to_string()],
            read_back: stand::ReadBack::Rows,
            loaded_by: stand::Loader::Init,
            script: None,
        }
    );
    assert_eq!(
        parse(GOOD).expect("good").entry("pg").expect("entry").seed,
        stand::Seed::Files {
            files: vec!["seeds/postgres.sql".to_string()],
            read_back: stand::ReadBack::Rows,
            loaded_by: stand::Loader::Init,
            script: None,
        }
    );
    let replicated = seed(
        "      seed: {files: [seeds/postgres.sql], read_back: rows, loaded_by: replication}\n",
    );
    assert!(matches!(
        parse(&replicated)
            .expect("a named loader parses")
            .entry("pg")
            .expect("entry")
            .seed,
        stand::Seed::Files {
            loaded_by: stand::Loader::Replication,
            ..
        }
    ));
    let scripted = seed(
        "      seed: {files: [seeds/postgres.sql], read_back: rows, loaded_by: setup_script, script: dev/a.py}\n",
    );
    assert!(matches!(
        parse(&scripted)
            .expect("a setup loader with its script parses")
            .entry("pg")
            .expect("entry")
            .seed,
        stand::Seed::Files {
            loaded_by: stand::Loader::SetupScript,
            script: Some(ref script),
            ..
        } if script == "dev/a.py"
    ));
    let no_rows = seed("").replace("role: batch", "role: pooler").replace(
        "      seed: {files: [seeds/postgres.sql], read_back: rows}\n",
        "",
    );
    assert_eq!(
        parse(&no_rows)
            .expect("a pooler parses")
            .entry("pg")
            .expect("entry")
            .seed,
        stand::Seed::NoRows
    );
    let seed_err: fn(&E) -> bool = |e| matches!(e, E::Seed { service, .. } if service == "pg");
    refused(vec![
        ("no seed", seed(""), is(seed_err)),
        (
            "no read-back",
            seed("      seed: {files: [seeds/generated/postgres.sql]}\n"),
            is(|e| matches!(e, E::Seed { why, .. } if why.contains("read_back"))),
        ),
        (
            "no files",
            seed("      seed: {read_back: rows}\n"),
            is(|e| matches!(e, E::Seed { why, .. } if why.contains("files"))),
        ),
        (
            "empty files",
            seed("      seed: {files: [], read_back: rows}\n"),
            is(seed_err),
        ),
        (
            "unknown read-back",
            seed("      seed: {files: [a.sql], read_back: hash}\n"),
            bad("seed.read_back"),
        ),
        (
            "unknown loader",
            seed("      seed: {files: [a.sql], read_back: rows, loaded_by: magic}\n"),
            bad("seed.loaded_by"),
        ),
        (
            "a setup loader without its script",
            seed("      seed: {files: [a.sql], read_back: rows, loaded_by: setup_script}\n"),
            is(|e| matches!(e, E::Seed { why, .. } if why.contains("script"))),
        ),
        (
            "a script on a loader that runs none",
            seed("      seed: {files: [a.sql], read_back: rows, script: dev/a.py}\n"),
            is(|e| matches!(e, E::Seed { why, .. } if why.contains("script"))),
        ),
        (
            "a script out of the repo",
            seed(
                "      seed: {files: [a.sql], read_back: rows, loaded_by: setup_script, script: ../a.py}\n",
            ),
            bad("seed.script"),
        ),
        (
            "a script that is no Python file",
            seed(
                "      seed: {files: [a.sql], read_back: rows, loaded_by: setup_script, script: dev/a.sh}\n",
            ),
            bad("seed.script"),
        ),
        (
            "a path out of the repo",
            seed("      seed: {files: [../a.sql], read_back: rows}\n"),
            bad("seed.files"),
        ),
        (
            "an absolute path",
            seed("      seed: {files: [/a.sql], read_back: rows}\n"),
            bad("seed.files"),
        ),
        (
            "not a seed file",
            seed("      seed: {files: [a.txt], read_back: rows}\n"),
            bad("seed.files"),
        ),
        (
            "a file named twice",
            seed("      seed: {files: [a.sql, a.sql], read_back: rows}\n"),
            bad("seed.files"),
        ),
        (
            "an unknown seed key",
            seed("      seed: {files: [a.sql], read_back: rows, hash: x}\n"),
            is(|e| matches!(e, E::UnknownKey { key, .. } if key.starts_with("seed."))),
        ),
        ("a seed word", seed("      seed: generated\n"), bad("seed")),
        (
            "a seed on an entry that holds no rows",
            GOOD.replace("role: batch", "role: pooler"),
            is(seed_err),
        ),
    ]);
}

#[test]
fn a_variable_resolves_in_composes_own_order_process_then_dotenv_then_default() {
    let url = |dotenv: &str, process: Lookup<'_>| {
        let source = Source {
            file: "fixture.yaml",
            text: GOOD,
            dotenv,
        };
        Stand::parse_with(&[source], process).map(|s| {
            s.entry("pg")
                .map(|e| e.compose_url().unwrap_or_default())
                .unwrap_or_default()
        })
    };
    let at = |port: &str| Ok(format!("postgresql://rivet@127.0.0.1:{port}/rivet"));
    let none: Lookup<'_> = &|_| None;
    let process: Lookup<'_> = &|n| (n == "RIVET_PG_PORT").then(|| "6001".to_string());
    assert_eq!(url("", none), at("5432"));
    assert_eq!(url("RIVET_PG_PORT=6002\n", none), at("6002"));
    assert_eq!(url("RIVET_PG_PORT=6002\n", process), at("6001"));
    assert_eq!(url("export RIVET_PG_PORT=\"6003\"\n", none), at("6003"));
    assert_eq!(
        url("# note\n\nRIVET_PG_PORT=6004 # inline\n", none),
        at("6004")
    );
    assert_eq!(url("RIVET_PG_PORT=\n", none), at("5432"));
    assert!(matches!(
        url("RIVET_PG_PORT=abc\n", none),
        Err(E::Port { .. })
    ));
    assert!(matches!(
        url("bad name=1\n", none),
        Err(E::DotEnv { line: 1, .. })
    ));
    assert!(matches!(
        url("# c\n\nA B=1\n", none),
        Err(E::DotEnv { line: 3, .. })
    ));
}

#[test]
fn a_template_reads_the_three_spellings_compose_uses_in_these_files() {
    let get = |spec: &str, env: &[(&str, &str)]| {
        let lookup = |n: &str| {
            env.iter()
                .find(|(k, _)| *k == n)
                .map(|(_, v)| (*v).to_string())
        };
        stand::Template::parse(spec).and_then(|t| t.resolve(&lookup))
    };
    assert_eq!(get("${A}", &[("A", "1")]), Ok("1".to_string()));
    assert_eq!(get("${A:-d}", &[]), Ok("d".to_string()));
    assert_eq!(get("${A:-d}", &[("A", "")]), Ok("d".to_string()));
    assert_eq!(get("${A-d}", &[("A", "")]), Ok(String::new()));
    assert_eq!(get("${A-d}", &[]), Ok("d".to_string()));
    assert_eq!(
        get("x${A:-1}y${B-2}z", &[("B", "9")]),
        Ok("x1y9z".to_string())
    );
    assert_eq!(get("${A}", &[]), Err(F::Unset("A".to_string())));
    assert_eq!(get("plain", &[]), Ok("plain".to_string()));
}

#[test]
fn the_compose_port_parser_reads_every_spelling() {
    let none: Lookup<'_> = &|_| None;
    let cases = [
        ("5432:5432", None, Some(5432)),
        ("127.0.0.1:5432:5432", Some("127.0.0.1"), Some(5432)),
        ("0.0.0.0:80:80/tcp", Some("0.0.0.0"), Some(80)),
        ("[::1]:80:80", Some("[::1]"), Some(80)),
        ("${HOST_PORT:-27018}:27017", None, Some(27018)),
        (
            "127.0.0.1:${HOST_PORT:-27018}:27017",
            Some("127.0.0.1"),
            Some(27018),
        ),
        (
            "127.0.0.1:${HOST_PORT-27018}:27017",
            Some("127.0.0.1"),
            Some(27018),
        ),
        ("8080", None, None),
    ];
    for (spec, ip, port) in cases {
        let p = stand::parse_short("svc", spec, none).expect("short form parses");
        assert_eq!((p.host_ip.as_deref(), p.host_port), (ip, port), "{spec}");
    }
    let unset = stand::parse_short("svc", "127.0.0.1:${HOST_PORT}:27017", none);
    assert!(
        matches!(
            unset,
            Err(E::Template {
                fault: F::Unset(_),
                ..
            })
        ),
        "{unset:?}"
    );
    let long: serde_yaml_ng::Value =
        serde_yaml_ng::from_str("{target: 80, published: 8080, host_ip: 127.0.0.1}").expect("yaml");
    let p = stand::parse_entry("svc", &long, none).expect("long form parses");
    assert_eq!(
        (p.host_ip.as_deref(), p.host_port, p.container_port),
        (Some("127.0.0.1"), Some(8080), Some(80))
    );
    let defaulted: serde_yaml_ng::Value =
        serde_yaml_ng::from_str("{target: 80, published: '${P:-8081}'}").expect("yaml");
    let p = stand::parse_entry("svc", &defaulted, none).expect("defaulted form parses");
    assert_eq!(
        (p.host_port, p.host_port_var.as_deref()),
        (Some(8081), Some("P"))
    );
}

#[test]
fn a_name_the_stand_does_not_hold_is_refused_as_not_in_stand() {
    let stand = parse(GOOD).expect("the good fixture parses");
    assert!(
        matches!(stand.entry("ghost"), Err(E::NotInStand { name }) if name == "ghost"),
        "{:?}",
        stand.entry("ghost")
    );
    assert!(stand.entry("pg").is_ok());
}

/// A service of a stand file with no healthcheck or no restart policy is refused naming it, entry or not.
#[test]
fn a_container_without_a_healthcheck_or_a_restart_policy_is_refused_naming_it() {
    let health = "    healthcheck: {test: [CMD, \"true\"]}\n";
    let restart = "    restart: unless-stopped\n";
    let extra = |body: &str| format!("{GOOD}  grafana:\n    image: y\n{body}");
    let no_health = |service: &'static str| -> Expect {
        Box::new(move |e| matches!(e, E::NoHealthcheck { service: s, .. } if s == service))
    };
    let no_restart = |service: &'static str| -> Expect {
        Box::new(move |e| matches!(e, E::NoRestart { service: s, .. } if s == service))
    };
    refused(vec![
        ("no healthcheck", with(health, ""), no_health("pg")),
        (
            "healthcheck disabled",
            with(health, "    healthcheck: {disable: true}\n"),
            no_health("pg"),
        ),
        (
            "healthcheck NONE",
            with(health, "    healthcheck: {test: [\"NONE\"]}\n"),
            no_health("pg"),
        ),
        ("no restart policy", with(restart, ""), no_restart("pg")),
        (
            "restart no",
            with(restart, "    restart: \"no\"\n"),
            no_restart("pg"),
        ),
        (
            "a service that is no entry",
            extra(restart),
            no_health("grafana"),
        ),
        (
            "a service that is no entry, restart",
            extra(health),
            no_restart("grafana"),
        ),
    ]);
    parse(&extra(&format!("{restart}{health}"))).expect("a service with both parses");
}
