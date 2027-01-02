//! The stand registry is read from the compose files (variables for addresses, `x-stand` for meaning); a hard-coded copy of a stand name must agree with it or not exist.

#[allow(dead_code)]
#[path = "../common/driven.rs"]
mod driven;
#[path = "../common/env.rs"]
pub(crate) mod env;
pub(crate) use driven::{drove, reach_second_service};
#[path = "../common/registry.rs"]
mod registry;
use crate::need::ENTRIES;
use crate::{need, stand};

use std::collections::BTreeSet;
use std::path::Path;

/// Every file under `dir` with one of `exts`, recursively, skipping build and scratch trees.
fn files(dir: &Path, exts: &[&str], out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        if p.is_dir() {
            if !matches!(
                name.as_str(),
                "target" | ".live-tmp" | "__pycache__" | "node_modules"
            ) {
                files(&p, exts, out);
            }
        } else if exts.iter().any(|x| name.ends_with(x)) {
            out.push(p);
        }
    }
}

/// The stand with every compose variable at its default, whatever the process environment holds.
fn compose_defaults() -> &'static stand::Stand {
    static DEFAULTS: std::sync::OnceLock<stand::Stand> = std::sync::OnceLock::new();
    DEFAULTS.get_or_init(|| {
        let parsed = stand::Stand::parse(&[
            (
                "docker-compose.yaml",
                include_str!("../../docker-compose.yaml"),
            ),
            (
                "dev/stand/docker-compose.yaml",
                include_str!("../../dev/stand/docker-compose.yaml"),
            ),
        ]);
        match parsed {
            Ok(stand) => stand,
            Err(e) => panic!("{e}"),
        }
    })
}

/// The compose services of both stand files, each variable at its default.
fn compose_services() -> Vec<stand::ComposeService> {
    let mut services = stand::read_services(
        include_str!("../../docker-compose.yaml"),
        "docker-compose.yaml",
    );
    services.extend(stand::read_services(
        include_str!("../../dev/stand/docker-compose.yaml"),
        "dev/stand/docker-compose.yaml",
    ));
    services
}

/// `tests/common/env.rs` parsed as Rust, so a quote in a comment is a comment.
fn env_file() -> syn::File {
    match syn::parse_file(include_str!("../common/env.rs")) {
        Ok(file) => file,
        Err(e) => panic!("tests/common/env.rs does not parse: {e}"),
    }
}

/// Every string literal env.rs code holds and every `u16` const it declares; doc comments and attributes are skipped.
#[derive(Default)]
struct EnvLiterals {
    strings: Vec<String>,
    ports: Vec<(String, u16)>,
}

impl EnvLiterals {
    fn macro_strings(&mut self, tokens: proc_macro2::TokenStream) {
        for tree in tokens {
            match tree {
                proc_macro2::TokenTree::Group(g) => self.macro_strings(g.stream()),
                proc_macro2::TokenTree::Literal(l) => {
                    if let Ok(s) = syn::parse_str::<syn::LitStr>(&l.to_string()) {
                        self.strings.push(s.value());
                    }
                }
                proc_macro2::TokenTree::Ident(_) | proc_macro2::TokenTree::Punct(_) => {}
            }
        }
    }
}

impl<'ast> syn::visit::Visit<'ast> for EnvLiterals {
    fn visit_attribute(&mut self, _: &'ast syn::Attribute) {}
    fn visit_lit_str(&mut self, lit: &'ast syn::LitStr) {
        self.strings.push(lit.value());
    }
    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        self.macro_strings(mac.tokens.clone());
    }
    fn visit_item_const(&mut self, item: &'ast syn::ItemConst) {
        if let (syn::Type::Path(ty), syn::Expr::Lit(lit)) = (&*item.ty, &*item.expr)
            && ty.path.is_ident("u16")
            && let syn::Lit::Int(n) = &lit.lit
            && let Ok(port) = n.base10_parse::<u16>()
        {
            self.ports.push((item.ident.to_string(), port));
        }
        syn::visit::visit_item_const(self, item);
    }
}

/// One `scheme://login@host:port/tail` of a string; a `{..}` part is filled in at run time.
struct Url<'a> {
    scheme: &'a str,
    login: Option<&'a str>,
    host: &'a str,
    port: &'a str,
    tail: &'a str,
}

/// Every URL in `text`, one per `://` that follows a scheme.
fn urls(text: &str) -> Vec<Url<'_>> {
    text.match_indices("://")
        .filter(|(at, _)| text[..*at].ends_with(|c: char| c.is_ascii_alphanumeric()))
        .map(|(at, _)| {
            let scheme = text[..at]
                .rsplit(|c: char| !c.is_ascii_alphanumeric())
                .next()
                .unwrap_or("");
            let rest = &text[at + 3..];
            let (authority, tail) =
                rest.split_at(rest.find(['/', '?', ';', '#']).unwrap_or(rest.len()));
            let (login, hostport) = match authority.rsplit_once('@') {
                Some((login, hostport)) => (Some(login), hostport),
                None => (None, authority),
            };
            let (host, port) = hostport.split_once(':').unwrap_or((hostport, ""));
            Url {
                scheme,
                login,
                host,
                port,
                tail,
            }
        })
        .collect()
}

/// A scheme as the entry's DSN spells it: ClickHouse serves its HTTPS port beside HTTP.
fn family(scheme: &str) -> &str {
    if scheme == "https" { "http" } else { scheme }
}

/// Whether `entry` serves `url`: same scheme, same login (user included), same database when the url is on the entry's own port.
fn serves(entry: &stand::Entry, url: &Url<'_>, own_port: bool) -> bool {
    let Some(dsn) = entry.compose_url() else {
        return url.login.is_none();
    };
    let Some(served) = urls(&dsn).into_iter().next() else {
        return false;
    };
    let login_ok = match url.login {
        Some(login) if login.contains('{') => true,
        login => login == served.login,
    };
    let tail_graded = own_port && !url.tail.contains('{') && !served.tail.is_empty();
    family(served.scheme) == family(url.scheme)
        && login_ok
        && (!tail_graded || url.tail == served.tail)
}

/// Why no compose service and entry serves `url`, or `Ok` when one does.
fn graded(url: &Url<'_>, services: &[stand::ComposeService]) -> Result<(), String> {
    let stand = compose_defaults();
    if !matches!(url.host, "127.0.0.1" | "localhost") {
        return Err(format!("host `{}` is not the stand's", url.host));
    }
    if url.port.contains('{') {
        let any = stand.entries().iter().any(|e| serves(e, url, false));
        return if any {
            Ok(())
        } else {
            Err("no entry has this scheme and login".to_string())
        };
    }
    let port: u16 = url.port.parse().map_err(|_not_a_port| {
        format!("port `{}` is neither a number nor a placeholder", url.port)
    })?;
    let publishers: Vec<&stand::ComposeService> = services
        .iter()
        .filter(|s| s.publishes.iter().any(|p| p.host_port == Some(port)))
        .collect();
    if publishers.is_empty() {
        return Err(format!("no compose service publishes host port {port}"));
    }
    let served = publishers
        .iter()
        .filter_map(|s| stand.entry(&s.name).ok())
        .any(|e| {
            let own_port = e.primary.as_ref().is_some_and(|p| p.host_port == port);
            if e.role == stand::Role::Proxy && !own_port {
                stand
                    .entries()
                    .iter()
                    .any(|upstream| serves(upstream, url, false))
            } else {
                serves(e, url, own_port)
            }
        });
    if served {
        Ok(())
    } else {
        Err(format!(
            "no entry on host port {port} serves this scheme, login and database"
        ))
    }
}

/// Every URL and port env.rs spells is served by a registry entry; nothing is skipped.
fn env_rs_refusals(file: &syn::File) -> Vec<String> {
    let mut found = EnvLiterals::default();
    syn::visit::Visit::visit_file(&mut found, file);
    let services = compose_services();
    let mut refused = Vec::new();
    for text in &found.strings {
        for url in urls(text) {
            if let Err(why) = graded(&url, &services) {
                refused.push(format!("`{text}`: {why}"));
            }
        }
    }
    for (name, port) in &found.ports {
        if !services
            .iter()
            .any(|s| s.publishes.iter().any(|p| p.host_port == Some(*port)))
        {
            refused.push(format!("{name} = {port}: no compose service publishes it"));
        }
    }
    refused
}

#[test]
fn env_rs_endpoints_are_the_compose_endpoints() {
    let _one = driven::tests::ONE_AT_A_TIME.lock();
    assert_eq!(
        env_rs_refusals(&env_file()),
        Vec::<String>::new(),
        "tests/common/env.rs spells endpoints the stand registry does not serve"
    );
}

/// A `live:` key names its entry by the marker a cell declares it with.
#[test]
fn every_live_name_is_the_need_marker_of_its_entry() {
    let mut named = 0;
    for entry in stand::stand().entries() {
        for (label, _) in &entry.live {
            assert!(
                ENTRIES.contains(&(label.as_str(), entry.service.as_str())),
                "the `x-stand` live key `{label}` of {} is not the marker tests/common/need.rs names that entry by",
                entry.service
            );
            named += 1;
        }
    }
    assert!(named > 0, "no entry carries a `live:` key");
}

#[test]
fn the_stand_answers_for_every_engine_destination_and_warehouse() {
    use stand::{Coverage, Role, Subject};
    let entries = compose_defaults().entries();
    let has = |subject: Subject, role: Role| {
        entries
            .iter()
            .any(|e| e.subject == subject && e.role == role)
    };
    for engine in rivet::config::SourceType::ALL {
        assert!(
            has(Subject::Engine(engine), Role::Batch),
            "{engine:?}: the compose file has no batch entry"
        );
        assert!(
            compose_defaults().primary_source(engine).is_ok(),
            "{engine:?}: no entry is `primary: true`"
        );
    }
    for destination in stand::DESTINATIONS {
        let covered = stand::destination_coverage(destination);
        assert_eq!(
            has(Subject::Destination(destination), Role::Store),
            matches!(covered, Coverage::Stand),
            "{destination:?}: coverage {covered:?} disagrees with the compose file"
        );
    }
    for warehouse in stand::WarehouseKind::ALL.iter().copied() {
        let covered = stand::warehouse_coverage(warehouse);
        assert_eq!(
            has(Subject::Warehouse(warehouse), Role::Warehouse),
            matches!(covered, Coverage::Stand),
            "{warehouse:?}: coverage {covered:?} disagrees with the compose file"
        );
    }
}

#[test]
fn every_load_target_maps_to_its_warehouse_kind() {
    use rivet::config::load::LoadTarget;
    use stand::WarehouseKind;
    let targets = [
        (
            LoadTarget::Bigquery {
                project: "p".into(),
                dataset: "d".into(),
            },
            WarehouseKind::Bigquery,
        ),
        (
            LoadTarget::Snowflake {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "k".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            },
            WarehouseKind::Snowflake,
        ),
        (
            LoadTarget::Clickhouse {
                url: rivet_core::facade::secret::Secret::new("http://h"),
                database: "d".into(),
                user: "u".into(),
                password_env: "P".into(),
                named_collection: None,
                ca_file: None,
                allow_plaintext: true,
            },
            WarehouseKind::Clickhouse,
        ),
        (LoadTarget::Iceberg, WarehouseKind::Iceberg),
    ];
    for (target, kind) in targets {
        assert_eq!(WarehouseKind::of(&target), kind);
    }
}

#[test]
fn a_moved_compose_port_moves_every_url_derived_from_it() {
    let text = include_str!("../../docker-compose.yaml");
    let source = |dotenv| stand::Source {
        file: "docker-compose.yaml",
        text,
        dotenv,
    };
    let url = |dotenv, process: stand::Lookup<'_>| {
        let parsed = stand::Stand::parse_with(&[source(dotenv)], process).expect("stand parses");
        parsed
            .entry("mysql-cdc")
            .expect("mysql-cdc entry")
            .compose_url()
    };
    let at = |port: &str| Some(format!("mysql://rivet:rivet@127.0.0.1:{port}/rivet"));
    assert_eq!(
        url("", &|_| None),
        at("3307"),
        "mysql-cdc moved in compose: update this guard"
    );
    assert_eq!(url("RIVET_MYSQL_CDC_PORT=3398\n", &|_| None), at("3398"));
    let process = |name: &str| (name == "RIVET_MYSQL_CDC_PORT").then(|| "3399".to_string());
    assert_eq!(url("RIVET_MYSQL_CDC_PORT=3398\n", &process), at("3399"));
    assert_ne!(
        at("3399"),
        stand::stand()
            .entry("mysql-cdc")
            .expect("mysql-cdc entry")
            .url()
    );
}

/// A set `url_env` moves the DSN and the probed address to the server it names, an empty one moves neither, and one without a port is refused.
#[test]
fn a_url_override_moves_the_dsn_and_the_probed_address_together() {
    let entry = stand::stand().entry("clickhouse").expect("entry");
    let at = |host: &str, port: u16| Some((host.to_string(), port));
    let (_, own) = entry.published_with(&|_| None).unwrap().expect("published");
    let own_url = format!("http://127.0.0.1:{own}");
    for (set, url, addr) in [
        (None, own_url.as_str(), at("127.0.0.1", own)),
        (Some(""), own_url.as_str(), at("127.0.0.1", own)),
        (
            Some("http://10.0.0.7:18123/?x=1"),
            "http://10.0.0.7:18123/?x=1",
            at("10.0.0.7", 18123),
        ),
    ] {
        let process = |var: &str| {
            set.filter(|_| var == "RIVET_TEST_CLICKHOUSE_URL")
                .map(str::to_string)
        };
        assert_eq!(entry.url_with(&process).unwrap().as_deref(), Some(url));
        assert_eq!(entry.published_with(&process).unwrap(), addr);
    }
    let portless = |_: &str| Some("http://ch.example".to_string());
    assert!(entry.published_with(&portless).is_err());
}

/// Every stream source (the CDC source a stream cell reads) sits in each live stack and in the scout stack when the scout lane reads its engine, so every live lane starts it.
#[test]
fn every_stream_source_is_in_every_live_stack() {
    let read = |path: &str| -> serde_yaml_ng::Value {
        let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
        serde_yaml_ng::from_str(&std::fs::read_to_string(file).expect(path)).expect(path)
    };
    let nightly = read(".github/workflows/nightly-live.yml");
    let scouted: BTreeSet<&str> =
        nightly["jobs"]["cdc-version-scout"]["strategy"]["matrix"]["include"]
            .as_sequence()
            .expect("the scout lane's matrix")
            .iter()
            .map(|row| row["engine"].as_str().expect("a scouted engine"))
            .collect();
    let registry = read("dev/stand/registry.yaml");
    let streams: BTreeSet<&str> = registry["dialects"]
        .as_mapping()
        .expect("the dialects")
        .values()
        .filter_map(|d| d["cdc_service"].as_str())
        .collect();
    let mut seen = BTreeSet::new();
    for entry in compose_defaults().entries() {
        if !entry.stream_source {
            continue;
        }
        seen.insert(entry.service.as_str());
        let scout = entry.wire().is_some_and(|w| scouted.contains(w.label()));
        let lanes = [stand::Stack::Lean, stand::Stack::Full]
            .into_iter()
            .chain(scout.then_some(stand::Stack::CdcScout));
        for stack in lanes {
            assert!(
                entry.stacks.contains(&stack),
                "stream source `{}` is not in the `{}` stack, so that lane starts no CDC source for it",
                entry.service,
                stack.label()
            );
        }
    }
    assert_eq!(
        seen, streams,
        "the stream sources are not the services the registry's dialects stream from"
    );
}

#[test]
fn the_json_view_is_the_committed_stand_json() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("dev/stand/stand.json");
    let mut want =
        serde_json::to_string_pretty(&compose_defaults().view()).expect("view serialises");
    want.push('\n');
    if std::env::var_os("RIVET_BLESS_STAND_JSON").is_some() {
        std::fs::write(&path, &want).expect("write dev/stand/stand.json");
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        have, want,
        "dev/stand/stand.json drifted from the compose files; regenerate with RIVET_BLESS_STAND_JSON=1"
    );
}

/// Every entry that names seed files names files the repo holds, and the read-back derives each table's rows from them (`dev/pytools/stand_seed.py --check`).
#[test]
fn every_seeded_entry_names_files_the_read_back_derives() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut seeded = 0;
    for entry in compose_defaults().entries() {
        if let stand::Seed::Files { files, .. } = &entry.seed {
            seeded += 1;
            for file in files {
                assert!(
                    root.join(file).exists(),
                    "{}: seed file {file} does not exist",
                    entry.service
                );
            }
        }
    }
    assert!(seeded > 0, "no stand entry names seed files");
    for args in [["--check"], ["--self-test"]] {
        let out = std::process::Command::new("python3")
            .args(["-m", "dev.pytools.stand_seed"])
            .args(args)
            .current_dir(root)
            .output()
            .unwrap_or_else(|e| panic!("run python3: {e}; python3 is a prerequisite"));
        assert_eq!(
            out.status.code(),
            Some(0),
            "stand_seed {args:?} fails:\n{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// Every primary source and every always-on row-holding engine entry is a source, every engine and role of a compose file that holds rows has a source and every source holds rows.
#[test]
fn the_stand_sources_cover_every_primary_and_always_on_engine() {
    let entries = compose_defaults().entries();
    let marked: std::collections::BTreeSet<&str> = entries
        .iter()
        .filter(|e| e.source)
        .map(|e| e.service.as_str())
        .collect();
    let required: std::collections::BTreeSet<&str> = entries
        .iter()
        .filter(|e| {
            e.primary_source
                || (matches!(e.subject, stand::Subject::Engine(_))
                    && e.role.holds_rows()
                    && e.gate.is_none())
        })
        .map(|e| e.service.as_str())
        .collect();
    let missing: Vec<_> = required.difference(&marked).collect();
    assert!(
        missing.is_empty(),
        "primary or always-on row-holding engine entries not marked `source: true`: {missing:?}"
    );
    let sourceless: std::collections::BTreeSet<String> = entries
        .iter()
        .filter(|g| g.role.holds_rows() && matches!(g.subject, stand::Subject::Engine(_)))
        .filter(|g| {
            !entries
                .iter()
                .any(|o| o.source && o.file == g.file && o.role == g.role && o.subject == g.subject)
        })
        .map(|g| format!("{}:{} ({} role)", g.file, g.service, g.role.label()))
        .collect();
    assert!(
        sourceless.is_empty(),
        "an engine and role of a compose file that hold rows but name no `source: true` entry: {sourceless:?}"
    );
    let rowless: Vec<_> = entries
        .iter()
        .filter(|e| e.source && !e.role.holds_rows())
        .map(|e| e.service.as_str())
        .collect();
    assert_eq!(
        rowless,
        Vec::<&str>::new(),
        "`source: true` entries whose role holds no rows"
    );
}

/// The rows dev/pytools/registry.py's self-test grades the Python resolver by, read here against the Rust one.
#[test]
fn the_shared_port_rows_resolve_here_as_in_python() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/stand_port_resolution.json");
    let text =
        std::fs::read_to_string(&path).expect("read tests/fixtures/stand_port_resolution.json");
    let table: serde_json::Value = serde_json::from_str(&text).expect("port rows parse");
    let rows = table["rows"].as_array().expect("a `rows` array");
    assert!(rows.len() >= 10, "the port rows file lost its rows");
    for row in rows {
        let service = row["service"].as_str().expect("service");
        let why = row["why"].as_str().expect("why");
        let env: std::collections::BTreeMap<String, String> = row["env"]
            .as_object()
            .expect("env")
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().expect("env value").to_string()))
            .collect();
        let process = |name: &str| env.get(name).cloned();
        let sources = [
            stand::Source {
                file: "docker-compose.yaml",
                text: include_str!("../../docker-compose.yaml"),
                dotenv: row["dotenv"].as_str().expect("dotenv"),
            },
            stand::Source {
                file: "dev/stand/docker-compose.yaml",
                text: include_str!("../../dev/stand/docker-compose.yaml"),
                dotenv: "",
            },
        ];
        let got = stand::Stand::parse_with(&sources, &process)
            .and_then(|s| s.entry(service).and_then(|e| e.port_at(&process)));
        let want = row["port"].as_u64().and_then(|p| u16::try_from(p).ok());
        assert_eq!(
            got.clone().ok().flatten(),
            want,
            "{service}: {why}: {got:?}"
        );
    }
}

#[test]
fn no_published_port_is_a_literal() {
    let mut literal = Vec::new();
    for file in ["docker-compose.yaml", "dev/stand/docker-compose.yaml"] {
        let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(file))
            .expect("compose file reads");
        for service in stand::read_services(&text, file) {
            for publish in &service.publishes {
                if publish.host_port_var.is_none() {
                    literal.push(format!(
                        "{file}: {} publishes {}",
                        service.name, publish.spec
                    ));
                }
            }
        }
    }
    assert_eq!(
        literal,
        Vec::<String>::new(),
        "write each published host port as ${{RIVET_<SERVICE>_PORT:-N}}"
    );
}

/// Published-port variables that predate the naming rule: (service, variable, why, what closes it).
const LEGACY_PORT_VARS: &[(&str, &str)] = &[
    ("mongo-rs", "MONGO_RS_HOST_PORT"), // 2026-12-13: kept, a renamed port variable breaks setups that export it; closes when the rename ships in the changelog
    ("mongo-auth-rs", "MONGO_AUTH_RS_HOST_PORT"), // 2026-12-13: kept, a renamed port variable breaks setups that export it; closes when the rename ships in the changelog
];

/// True when `var` is `RIVET_<SERVICE>_PORT`, optionally followed by `_<container port>`, for `service`.
fn port_var_names_its_service(service: &str, var: &str) -> bool {
    let stem = format!("RIVET_{}_PORT", service.to_uppercase().replace('-', "_"));
    match var.strip_prefix(&stem) {
        Some("") => true,
        Some(rest) => rest
            .strip_prefix('_')
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())),
        None => false,
    }
}

#[test]
fn every_published_port_variable_is_named_after_its_own_service() {
    let mut wrong = Vec::new();
    let mut live_legacy = Vec::new();
    for file in ["docker-compose.yaml", "dev/stand/docker-compose.yaml"] {
        let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(file))
            .expect("compose file reads");
        for service in stand::read_services(&text, file) {
            for publish in &service.publishes {
                let Some(var) = publish.host_port_var.as_deref() else {
                    continue;
                };
                let legacy = LEGACY_PORT_VARS.contains(&(service.name.as_str(), var));
                if legacy && !port_var_names_its_service(&service.name, var) {
                    live_legacy.push((service.name.clone(), var.to_string()));
                }
                if !legacy && !port_var_names_its_service(&service.name, var) {
                    wrong.push(format!("{file}: {} publishes under {var}", service.name));
                }
            }
        }
    }
    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "name a published port variable RIVET_<SERVICE>_PORT after its own service"
    );
    let stale: Vec<String> = LEGACY_PORT_VARS
        .iter()
        .filter(|(service, var)| {
            !live_legacy.contains(&((*service).to_string(), (*var).to_string()))
        })
        .map(|(service, var)| format!("{service} {var}"))
        .collect();
    assert_eq!(
        stale,
        Vec::<String>::new(),
        "LEGACY_PORT_VARS rows that no longer match a published port of their service: delete them"
    );
}

#[test]
fn a_port_variable_of_another_service_is_refused() {
    assert!(port_var_names_its_service(
        "mysql-stmt-80",
        "RIVET_MYSQL_STMT_80_PORT"
    ));
    assert!(port_var_names_its_service(
        "mongos",
        "RIVET_MONGOS_PORT_27017"
    ));
    assert!(!port_var_names_its_service(
        "mysql-stmt-80",
        "RIVET_MONGOS_PORT_3306"
    ));
    assert!(!port_var_names_its_service("mongo", "RIVET_MONGOS_PORT"));
}

#[test]
fn no_dsn_password_is_a_literal() {
    for file in ["docker-compose.yaml", "dev/stand/docker-compose.yaml"] {
        let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(file))
            .expect("compose file reads");
        let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).expect("compose parses");
        let services = doc["x-stand"]["services"]
            .as_mapping()
            .expect("x-stand services");
        for (name, entry) in services {
            let Some(dsn) = entry["dsn"].as_str() else {
                continue;
            };
            let mut masked = String::new();
            let mut rest = dsn;
            while let Some(at) = rest.find("${") {
                masked.push_str(&rest[..at]);
                masked.push('\u{1}');
                rest = rest[at..].split_once('}').map_or("", |(_, tail)| tail);
            }
            masked.push_str(rest);
            let password = masked
                .split_once("://")
                .and_then(|(_, rest)| rest.split_once("@{addr}"))
                .and_then(|(userinfo, _)| userinfo.split_once(':'))
                .map(|(_, password)| password);
            assert!(
                password.is_none_or(|p| p == "\u{1}"),
                "{file}: `{}` writes its dsn password as a literal; use a ${{RIVET_<FAMILY>_PASSWORD:-default}} variable",
                name.as_str().unwrap_or("?")
            );
        }
    }
}

#[test]
fn compose_files_are_found_by_name() {
    assert!(
        stand::is_compose_name("docker-compose.yaml")
            && stand::is_compose_name("docker-compose.2.10.yaml")
    );
    assert!(stand::is_compose_name("compose.yml") && !stand::is_compose_name("compose.rs"));
    assert!(
        !stand::is_compose_name("registry.yaml") && !stand::is_compose_name("docker-compose.json")
    );
}

#[test]
fn no_bigquery_dataset_name_is_spelled_outside_the_registry() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    for dir in ["tests", "dev"] {
        files(&root.join(dir), &[".rs", ".py", ".sh"], &mut all);
    }
    all.push(root.join("Makefile"));
    let spelled = regex::Regex::new(
        r#"["'=]\s*(rivet_(e2e|matrix|blessed[a-z_]*|same_[a-z_]+|partner_[a-z_]+|tmp_[a-z_]*))\b"#,
    )
    .unwrap();
    let mut offenders = Vec::new();
    for f in all
        .into_iter()
        .filter(|f| !f.ends_with("dev/pytools/registry.py"))
    {
        let text = std::fs::read_to_string(&f).unwrap_or_default();
        for (n, line) in text.lines().enumerate() {
            for c in spelled.captures_iter(line) {
                offenders.push(format!(
                    "{}:{}: {}",
                    f.strip_prefix(root).unwrap().display(),
                    n + 1,
                    &c[1]
                ));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "BigQuery dataset names belong in dev/stand/registry.yaml (read them via tests/common/registry.rs or \
         dev/pytools/registry.py):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn no_warehouse_project_or_bucket_is_spelled_outside_the_registry() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    for dir in ["tests", "dev", ".github"] {
        files(&root.join(dir), &[".rs", ".py", ".sh", ".yml"], &mut all);
    }
    all.push(root.join("Makefile"));
    let names = [
        registry::stand()["bigquery"]["project"].as_str().unwrap(),
        registry::stand()["gcs"]["bucket"].as_str().unwrap(),
    ];
    let offenders: Vec<String> = all
        .iter()
        .filter(|f| !f.ends_with("dev/pytools/registry.py"))
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            text.lines()
                .enumerate()
                .filter(|(_, l)| {
                    names.iter().any(|n| {
                        ['"', '\'', '=']
                            .iter()
                            .any(|q| l.contains(&format!("{q}{n}")))
                    })
                })
                .map(|(n, _)| format!("{}:{}", f.strip_prefix(root).unwrap().display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "the warehouse project and bucket belong in dev/stand/registry.yaml (read them via \
         tests/common/registry.rs `warehouse` or dev/pytools/registry.py `warehouse`):\n{}",
        offenders.join("\n")
    );
}

#[test]
fn the_harness_names_no_endpoint_of_its_own() {
    let text =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/harness/mod.rs"))
            .unwrap();
    assert!(
        !text.contains("127.0.0.1:") && !text.contains("\"rivet_bench\""),
        "tests/harness/mod.rs must read hosts, ports and databases from dev/stand/registry.yaml"
    );
}

#[test]
fn the_python_harness_runs_the_pinned_duckdb_never_a_binary_on_path() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut all = Vec::new();
    files(&root.join("dev"), &[".py"], &mut all);
    let bare = regex::Regex::new(r#"[\[(,]\s*"duckdb"\s*,|which\(\s*"duckdb"\s*\)"#).unwrap();
    let offenders: Vec<String> = all
        .iter()
        .filter(|f| !f.ends_with("dev/pytools/duckcli.py"))
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            text.lines()
                .enumerate()
                .filter(|(_, l)| bare.is_match(l))
                .map(|(n, _)| format!("{}:{}", f.strip_prefix(root).unwrap().display(), n + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "run DuckDB through dev/pytools/duckcli.py (`*DUCKDB`, the uv-pinned package), not the `duckdb` on PATH:\n{}",
        offenders.join("\n")
    );
}
