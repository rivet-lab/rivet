//! ADR-0043 H14 step 2, one seed per engine: three counts, each zero, of the seed files and stand entries that are not the one seed.

use super::stand::{ComposeService, Seed, Stand, Subject, read_services, stand, tracked_paths};
use regex::Regex;
use rivet::config::SourceType;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

const SHARED_TABLES: [&str; 3] = ["users", "orders", "events"];
const IDENT: &str = r#"(?:"[^"]+"|`[^`]+`|\[[^\]]+\]|\w+)"#;

/// Every `(schema, table)` a SQL text creates, lowercased, with an empty schema for a bare name.
fn created_tables(text: &str) -> BTreeSet<(String, String)> {
    static TABLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"(?i)\bcreate\s+(?:or\s+replace\s+)?(?:(?:global|local)\s+)?(?:unlogged\s+|temp(?:orary)?\s+)?table\s+(?:if\s+not\s+exists\s+)?({IDENT}(?:\s*\.\s*{IDENT})*)"
        ))
        .expect("table regex")
    });
    static PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(IDENT).expect("identifier regex"));
    TABLE
        .captures_iter(text)
        .filter_map(|c| {
            let mut parts: Vec<String> = PART
                .find_iter(c.get(1)?.as_str())
                .map(|m| {
                    m.as_str()
                        .trim_matches(|ch| matches!(ch, '"' | '`' | '[' | ']'))
                        .to_lowercase()
                })
                .collect();
            let table = parts.pop()?;
            Some((parts.pop().unwrap_or_default(), table))
        })
        .collect()
}

/// Every collection a mongosh text creates or writes, lowercased: a `fill("name", ...)` of the seed helper, a `createCollection("name")`, any `getCollection("name")`, or a write to `name` spelled `.name.` or `["name"].`.
fn created_collections(text: &str) -> BTreeSet<String> {
    static COMMENT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)/\*.*?\*/|//[^\n]*").expect("comment regex"));
    static MADE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r#"\b(?:fill|createCollection|createView|getCollection)\(\s*["'](\w+)["']"#,
            r#"|\[\s*["'](\w+)["']\s*\]\s*\.\s*(?:insert\w*|bulkWrite|save|replaceOne|update\w*|createIndex)\("#,
            r"|\.\s*(\w+)\s*\.\s*(?:insert\w*|bulkWrite|save|replaceOne|update\w*|createIndex)\(",
        ))
        .expect("collection regex")
    });
    let code = COMMENT.replace_all(text, "");
    MADE.captures_iter(&code)
        .filter_map(|c| (1..=3).find_map(|i| c.get(i)))
        .map(|m| m.as_str().to_lowercase())
        .collect()
}

/// The databases and schemas a SQL text creates, lowercased.
fn own_namespaces(text: &str) -> BTreeSet<String> {
    static OWN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\bcreate\s+(?:database|schema)\s+(?:if\s+not\s+exists\s+)?["`\[]?(\w+)"#)
            .expect("own regex")
    });
    OWN.captures_iter(text)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_lowercase()))
        .collect()
}

/// Whether a SQL text creates `users`, `orders` or `events` outside a database or schema the same text creates.
fn creates_shared_table(text: &str) -> bool {
    let own = own_namespaces(text);
    created_tables(text)
        .into_iter()
        .any(|(schema, table)| SHARED_TABLES.contains(&table.as_str()) && !own.contains(&schema))
}

/// Whether a seed-shaped file creates `users`, `orders` or `events`: a mongosh file as collections, any other as SQL tables.
fn creates_shared(path: &str, text: &str) -> bool {
    if path.ends_with(".js") {
        created_collections(text)
            .iter()
            .any(|c| SHARED_TABLES.contains(&c.as_str()))
    } else {
        creates_shared_table(text)
    }
}

/// The engines that have their one `seeds/<engine>.sql` or `seeds/<engine>.js`.
fn folded(paths: &[String]) -> Vec<SourceType> {
    SourceType::ALL
        .iter()
        .copied()
        .filter(|e| paths.iter().any(|p| seed_engine(p) == Some(*e)))
        .collect()
}

/// The engines of each file a stand entry names as seed files; a file no entry names has no engine on record.
fn file_engines(stand: &Stand) -> BTreeMap<&str, Vec<SourceType>> {
    let mut out: BTreeMap<&str, Vec<SourceType>> = BTreeMap::new();
    for e in stand.entries() {
        if let (Seed::Files { files, .. }, Subject::Engine(engine)) = (&e.seed, e.subject) {
            for f in files {
                out.entry(f.as_str()).or_default().push(engine);
            }
        }
    }
    out
}

/// The folded engines a file is a seed of, by the stand entries that name it; `None` for a file no entry names.
fn linked_engines(
    path: &str,
    named: &BTreeMap<&str, Vec<SourceType>>,
    folded: &[SourceType],
) -> Option<Vec<SourceType>> {
    named.get(path).map(|engines| {
        folded
            .iter()
            .copied()
            .filter(|e| engines.contains(e))
            .collect()
    })
}

/// Every tracked `.sql` or `.js` file outside the engines' seeds that creates `users`, `orders` or `events` for a folded engine.
fn shared_table_files(root: &Path, stand: &Stand) -> Vec<String> {
    let paths = seed_shaped_paths(root);
    let (folded, named) = (folded(&paths), file_engines(stand));
    paths
        .iter()
        .filter(|p| seed_engine(p).is_none())
        .filter(|p| linked_engines(p, &named, &folded).is_none_or(|engines| !engines.is_empty()))
        .filter(|p| std::fs::read_to_string(root.join(p)).is_ok_and(|t| creates_shared(p, &t)))
        .cloned()
        .collect()
}

/// The repo paths a Rust file reads as text at compile time through `include_str!` or `include_bytes!`.
fn included_paths(rust_path: &str, text: &str) -> Vec<String> {
    static INCLUDE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"include_(?:str|bytes)!\(\s*"([^"]+)"\s*\)"#).expect("include regex")
    });
    let dir = Path::new(rust_path).parent().unwrap_or(Path::new(""));
    INCLUDE
        .captures_iter(text)
        .filter_map(|c| {
            let mut out = PathBuf::new();
            for part in dir.join(c.get(1)?.as_str()).components() {
                match part {
                    Component::ParentDir => {
                        out.pop();
                    }
                    Component::CurDir => {}
                    Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                        out.push(part);
                    }
                }
            }
            out.to_str().map(str::to_owned)
        })
        .collect()
}

/// The tracked `.sql` and `.js` files a Rust test reads as input text: a fixture the stand never loads, so not a seed.
fn test_inputs(root: &Path, paths: &[String]) -> BTreeSet<String> {
    paths
        .iter()
        .filter(|p| p.ends_with(".rs"))
        .filter_map(|p| std::fs::read_to_string(root.join(p)).ok().map(|t| (p, t)))
        .flat_map(|(p, t)| included_paths(p, &t))
        .filter(|p| is_seed_shaped(p))
        .collect()
}

/// Whether a path is SQL or mongosh text, the two forms a seed takes.
fn is_seed_shaped(path: &str) -> bool {
    path.ends_with(".sql") || path.ends_with(".js")
}

/// Every tracked `.sql` or `.js` path under `root` that no Rust test reads as input text.
fn seed_shaped_paths(root: &Path) -> Vec<String> {
    let all = tracked_paths(root);
    let inputs = test_inputs(root, &all);
    all.into_iter()
        .filter(|p| is_seed_shaped(p) && !inputs.contains(p))
        .collect()
}

/// The engine a `seeds/<engine>.sql` or `seeds/<engine>.js` path is the one seed of.
fn seed_engine(path: &str) -> Option<SourceType> {
    let name = path
        .strip_prefix("seeds/")?
        .strip_suffix(".sql")
        .or_else(|| path.strip_prefix("seeds/")?.strip_suffix(".js"))
        .filter(|e| !e.contains('/'))?;
    SourceType::ALL.iter().copied().find(|e| e.label() == name)
}

/// Whether a file's text recreates a table or collection the seed text creates, read in the form of the seed path (`.js` as collections, any other as SQL tables); a bare table name matches the same name in any schema, and a table in a database or schema only the file creates is another object.
fn recreates_seed_table(seed_path: &str, seed: &str, text: &str) -> bool {
    if seed_path.ends_with(".js") {
        let seeded = created_collections(seed);
        return created_collections(text).iter().any(|c| seeded.contains(c));
    }
    let seed_own = own_namespaces(seed);
    let own: BTreeSet<String> = own_namespaces(text)
        .difference(&seed_own)
        .cloned()
        .collect();
    let seeded = created_tables(seed);
    created_tables(text)
        .iter()
        .filter(|(schema, _)| !own.contains(schema))
        .any(|(schema, table)| {
            seeded
                .iter()
                .any(|(s, t)| t == table && (s.is_empty() || schema.is_empty() || s == schema))
        })
}

/// Whether two paths are the same form of seed text, both mongosh or both SQL.
fn same_form(a: &str, b: &str) -> bool {
    a.ends_with(".js") == b.ends_with(".js")
}

/// Every `file (engine seed)` pair where a tracked `.sql` or `.js` file outside every engine's one seed recreates a table or collection that seed creates, of the same form; a file the stand names is compared with the seeds of the engines whose entries name it, a file no entry names with every seed.
fn seed_tables_created_elsewhere(root: &Path, stand: &Stand) -> Vec<String> {
    let paths = seed_shaped_paths(root);
    let read = |p: &str| std::fs::read_to_string(root.join(p)).unwrap_or_default();
    let seeds: Vec<(SourceType, &String, String)> = paths
        .iter()
        .filter_map(|p| seed_engine(p).map(|e| (e, p, read(p))))
        .collect();
    let (named, folded) = (file_engines(stand), folded(&paths));
    paths
        .iter()
        .filter(|p| seed_engine(p).is_none())
        .flat_map(|p| {
            let text = read(p);
            let at_stake = linked_engines(p, &named, &folded).unwrap_or_else(|| folded.clone());
            seeds
                .iter()
                .filter(|(engine, seed_path, _)| {
                    at_stake.contains(engine) && same_form(p, seed_path)
                })
                .filter(|(_, seed_path, seed)| recreates_seed_table(seed_path, seed, &text))
                .map(|(engine, _, _)| format!("{p} ({} seed)", engine.label()))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Every service of a folded engine, as `file:service`, whose image is the image of a row-holding entry and that is neither a seeded entry nor an entry of a role that holds no rows.
fn unseeded(
    stand: &Stand,
    files: &[(String, Vec<ComposeService>)],
    folded: &[SourceType],
) -> Vec<String> {
    let entry = |file: &str, name: &str| {
        stand
            .entries()
            .iter()
            .find(|e| e.file == file && e.service == name)
    };
    let images: BTreeMap<&str, SourceType> = files
        .iter()
        .flat_map(|(file, services)| {
            services.iter().filter_map(move |s| {
                let e = entry(file, &s.name)
                    .filter(|e| e.role.holds_rows() && e.seed != Seed::NoRows)?;
                match e.subject {
                    Subject::Engine(engine) => Some((s.image.as_deref()?, engine)),
                    Subject::Destination(_) | Subject::Warehouse(_) | Subject::Infra => None,
                }
            })
        })
        .collect();
    files
        .iter()
        .flat_map(|(file, services)| {
            services
                .iter()
                .filter(|s| {
                    s.image
                        .as_deref()
                        .and_then(|i| images.get(i))
                        .is_some_and(|engine| folded.contains(engine))
                })
                .filter(|s| {
                    entry(file, &s.name).is_none_or(|e| {
                        e.role.holds_rows() && !matches!(e.seed, Seed::Files { .. })
                    })
                })
                .map(move |s| format!("{file}:{}", s.name))
        })
        .collect()
}

/// The compose files the stand reads, each with its services.
fn stand_files(root: &Path, stand: &Stand) -> Vec<(String, Vec<ComposeService>)> {
    let files: BTreeSet<&str> = stand.entries().iter().map(|e| e.file.as_str()).collect();
    files
        .into_iter()
        .map(|f| {
            let text = std::fs::read_to_string(root.join(f)).expect("a stand compose file reads");
            (f.to_string(), read_services(&text, f))
        })
        .collect()
}

/// Whether a text names the seeded marker a seed's last step writes and a healthcheck requires.
fn names_marker(text: &str) -> bool {
    static MARKER: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"rivet[_-]seeded").expect("marker regex"));
    MARKER.is_match(text)
}

/// The last non-blank line of a text.
fn last_line(text: &str) -> &str {
    text.lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or_default()
}

/// Why a seeded service can come up healthy on a data directory a failed first boot left part-loaded, `None` when it cannot: a service whose data lives in memory is emptied by a restart, one with no init hook and no seeding entrypoint is loaded from elsewhere (a base backup, a setup script); any other writes the marker last and requires it in its healthcheck.
fn marker_gap(svc: &ComposeService, read: &dyn Fn(&str) -> String) -> Option<&'static str> {
    let by_entrypoint = svc.entrypoint.as_deref().is_some_and(names_marker);
    if !svc.tmpfs.is_empty() || (svc.init_mounts.is_empty() && !by_entrypoint) {
        return None;
    }
    if !svc.healthcheck.as_deref().is_some_and(names_marker) {
        return Some("its healthcheck does not require the seeded marker");
    }
    let by_init_hook = svc
        .last_init_mount()
        .is_some_and(|m| names_marker(last_line(&read(&m.source))));
    (!by_entrypoint && !by_init_hook)
        .then_some("neither its entrypoint nor the last file of its init hook ends by writing the seeded marker")
}

/// Every seeded entry's service, as `file:service: reason`, that can come up healthy on a part-loaded data directory.
fn unmarked(root: &Path, stand: &Stand) -> Vec<String> {
    stand
        .entries()
        .iter()
        .filter(|e| e.role.holds_rows() && matches!(e.seed, Seed::Files { .. }))
        .filter_map(|e| {
            let dir = root.join(&e.file).parent()?.to_path_buf();
            let text = std::fs::read_to_string(root.join(&e.file)).ok()?;
            let svc = read_services(&text, &e.file)
                .into_iter()
                .find(|s| s.name == e.service)?;
            let read = |source: &str| {
                std::fs::read_to_string(dir.join(source.trim_start_matches("./")))
                    .unwrap_or_default()
            };
            marker_gap(&svc, &read).map(|why| format!("{}:{}: {why}", e.file, e.service))
        })
        .collect()
}

/// `what: n sites: ...` when there are any, naming the sites.
fn verdict(what: &str, got: &[String]) -> Option<String> {
    (!got.is_empty()).then(|| {
        format!(
            "{what}: {} site(s), fold each into the engine's one seed: {}",
            got.len(),
            got.join(", ")
        )
    })
}

/// The three counts are empty over the SQL and mongosh files no test reads as input text: files creating `users`/`orders`/`events`, files recreating a seed's table or collection, and row-holding containers that name no seed.
#[test]
fn every_engine_with_its_one_seed_has_nothing_else_creating_its_tables() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let stand = stand();
    let engines = folded(&seed_shaped_paths(root));
    let problems: Vec<String> = [
        verdict(
            "files that create users/orders/events",
            &shared_table_files(root, stand),
        ),
        verdict(
            "files outside an engine's one seed that create a table or collection it creates",
            &seed_tables_created_elsewhere(root, stand),
        ),
        verdict(
            "row-holding containers that name no seed",
            &unseeded(stand, &stand_files(root, stand), &engines),
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert_eq!(problems.join("\n"), "", "a site is not the one seed");
}

/// A table of the shared names counts bare, quoted or under a schema the text does not create; one in the text's own database does not.
#[test]
fn a_shared_table_counts_unless_it_lives_in_the_files_own_database() {
    assert!(creates_shared_table("CREATE TABLE users (id INT);"));
    assert!(creates_shared_table(
        "create table if not exists `orders`(id int);"
    ));
    assert!(creates_shared_table("CREATE TABLE dbo.events (id INT);"));
    assert!(creates_shared_table("CREATE TABLE [dbo].[users] (id INT);"));
    assert!(!creates_shared_table(
        "CREATE DATABASE st_ascii;\nCREATE TABLE `st_ascii`.`orders` (id INT);"
    ));
    assert!(!creates_shared_table(
        "CREATE TABLE users_archive (id INT);"
    ));
    assert!(!creates_shared_table("INSERT INTO users VALUES (1);"));
}

/// A container of a row-holding image counts unless its entry names seed files or holds no rows; an entry that holds rows without seed files does not parse.
#[test]
fn a_row_holding_container_without_seed_files_counts() {
    let compose = "x-stand:\n  project: p\n  services:\n    pg:\n      role: batch\n      seed: {files: [seeds/postgres.sql], read_back: rows}\n      engine: postgres\n    bouncer:\n      role: pooler\n      engine: postgres\nservices:\n  pg: {image: \"postgres:16\"}\n  pgc: {image: \"postgres:16@sha256:ab\"}\n  bare: {image: postgres}\n  bouncer: {image: postgres}\n  other: {image: \"redis:7\"}\n";
    let stand = Stand::parse(&[("c.yaml", compose)]).expect("fixture stand parses");
    let files = vec![("c.yaml".to_string(), read_services(compose, "c.yaml"))];
    let pg = [SourceType::Postgres];
    assert_eq!(unseeded(&stand, &files, &pg), ["c.yaml:pgc", "c.yaml:bare"]);
    let mysql = [SourceType::Mysql];
    assert!(unseeded(&stand, &files, &mysql).is_empty());
}

/// Whatever the path, a file that creates a table the engine's one seed creates counts, in any create spelling, bare or qualified by the default schema; one in a namespace only the file creates does not.
#[test]
fn a_table_of_the_seed_created_elsewhere_counts() {
    assert_eq!(
        seed_engine("seeds/postgres.sql"),
        Some(SourceType::Postgres)
    );
    assert_eq!(seed_engine("seeds/mysql.sql"), Some(SourceType::Mysql));
    assert_eq!(seed_engine("seeds/common/mysql.sql"), None);
    assert_eq!(seed_engine("seeds/fixture.sql"), None);
    let seed = "CREATE SCHEMA ext;\nCREATE TABLE ext.bigint_pk_dual_ts (id INT);\nCREATE TABLE page_views (id INT);\nCREATE TABLE content_items (id INT);";
    let counts = |text: &str| recreates_seed_table("seeds/postgres.sql", seed, text);
    assert!(counts("CREATE TABLE ext.bigint_pk_dual_ts (id INT);"));
    assert!(counts("CREATE TABLE page_views (id INT);"));
    assert!(counts("CREATE TABLE content_items (id INT);"));
    assert!(counts("CREATE UNLOGGED TABLE page_views (id INT);"));
    assert!(counts(
        "CREATE TEMP TABLE IF NOT EXISTS page_views (id INT);"
    ));
    assert!(counts("CREATE TABLE public.page_views (id INT);"));
    assert!(counts("CREATE TABLE \"public\".\"page_views\" (id INT);"));
    assert!(counts("CREATE TABLE page_views AS SELECT 1 AS id;"));
    assert!(counts(
        "CREATE SCHEMA ext;\nCREATE TABLE ext.bigint_pk_dual_ts (id INT);"
    ));
    assert!(counts("CREATE TABLE other.page_views (id INT);"));
    assert!(!counts("CREATE TABLE other.bigint_pk_dual_ts (id INT);"));
    assert!(!counts("CREATE TABLE page_views_archive (id INT);"));
    assert!(!counts(
        "CREATE SCHEMA other;\nCREATE TABLE other.page_views (id INT);"
    ));
    assert!(recreates_seed_table(
        "seeds/mssql.sql",
        "CREATE TABLE dbo.page_views (id INT);",
        "CREATE TABLE page_views (id INT);"
    ));
    assert!(!recreates_seed_table(
        "seeds/mssql.sql",
        "CREATE TABLE dbo.page_views (id INT);",
        "CREATE TABLE [other].[page_views] (id INT);"
    ));
}

/// A file a Rust test reads with `include_str!` or `include_bytes!` is test input resolved from the test's own directory, whatever its path; a file no test includes is not.
#[test]
fn a_file_a_test_includes_is_input_text_not_a_seed() {
    let rust = "let a = include_str!(\"fixtures/migrations/001.sql\");\nlet b = include_bytes!(\"../seeds/x.sql\");\nlet c = include_str!(concat!(env!(\"X\"), \"/y.sql\"));";
    assert_eq!(
        included_paths("tests/chunked.rs", rust),
        ["tests/fixtures/migrations/001.sql", "seeds/x.sql"]
    );
    assert!(included_paths("tests/chunked.rs", "let d = \"fixtures/z.sql\";").is_empty());
}

/// A file is a seed of the folded engines whose entries name it; a file no entry names belongs to no engine.
#[test]
fn a_file_is_attributed_by_the_entries_that_name_it() {
    let named: BTreeMap<&str, Vec<SourceType>> = BTreeMap::from([
        ("a.sql", vec![SourceType::Mssql]),
        ("b.sql", vec![SourceType::Mongo]),
    ]);
    let folded = [SourceType::Postgres, SourceType::Mssql];
    assert_eq!(
        linked_engines("a.sql", &named, &folded),
        Some(vec![SourceType::Mssql])
    );
    assert_eq!(linked_engines("b.sql", &named, &folded), Some(vec![]));
    assert_eq!(linked_engines("c.sql", &named, &folded), None);
}

/// A mongosh text creates the collections it loads through the seed helper, creates, or inserts into, by any spelling; a comment or another call does not.
#[test]
fn a_collection_counts_in_any_mongosh_spelling() {
    let set = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<BTreeSet<_>>();
    assert_eq!(
        created_collections("fill(\"Users\", SIZES.users, f, 1);\nfill('orders', 5, f, 1);"),
        set(&["users", "orders"])
    );
    assert_eq!(
        created_collections(
            "db.createCollection(\"events\");\nD.users.insertMany([{}]);\ndb.getCollection('orders').insertOne({});"
        ),
        set(&["events", "users", "orders"])
    );
    assert_eq!(
        created_collections("db.getSiblingDB(\"harmdb\").t.insertMany([{}]);"),
        set(&["t"])
    );
    assert_eq!(
        created_collections(
            "db[\"content_items\"].insertOne({});\nD['Pages'].updateOne({}, {});\nconst c = db.getCollection(\"views\");\ndb.done.replaceOne({}, {}, {});\ndb.audit.createIndex({a: 1});"
        ),
        set(&["content_items", "pages", "views", "done", "audit"])
    );
    assert!(
        created_collections("// fill(\"users\", 1, f, 1)\n/* db.users.insertOne({}) */\ndb.users.find({});\ndb.users.drop();").is_empty()
    );
    assert!(creates_shared(
        "x.js",
        "db.getSiblingDB('rivet').events.insertOne({});"
    ));
    assert!(!creates_shared(
        "x.js",
        "db.getSiblingDB('rivet').audit.insertOne({});"
    ));
    assert!(creates_shared("x.sql", "CREATE TABLE users (id INT);"));
    assert!(!creates_shared("x.sql", "db.users.insertOne({});"));
}

/// A mongosh file that loads a collection the Mongo seed loads counts; one that loads others does not; a SQL seed is compared as SQL.
#[test]
fn a_collection_of_the_mongo_seed_created_elsewhere_counts() {
    assert_eq!(seed_engine("seeds/mongo.js"), Some(SourceType::Mongo));
    assert_eq!(seed_engine("seeds/wide_rows/mongo.js"), None);
    assert_eq!(seed_engine("seeds/fixture.js"), None);
    let seed = "fill(\"users\", 1, f, 1);\nfill(\"content_items\", 1, f, 1);";
    let counts = |text: &str| recreates_seed_table("seeds/mongo.js", seed, text);
    assert!(counts("db.content_items.insertMany([{}]);"));
    assert!(counts("D.createCollection(\"users\");"));
    assert!(!counts("db.getSiblingDB(\"harmdb\").t.insertMany([{}]);"));
    assert!(!counts("db.users.find({});"));
    assert!(same_form("a.js", "b.js") && same_form("a.sql", "b.sql"));
    assert!(!same_form("a.sql", "b.js"));
}

/// A seeded service must write the seeded marker as the last step of its seed and require it in its healthcheck, so a first boot that failed or was killed is unhealthy after a restart; a service whose data lives in memory is exempt.
#[test]
fn every_seeded_service_requires_its_seeded_marker() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    assert_eq!(unmarked(root, stand()), Vec::<String>::new());
}

/// The marker is required by the healthcheck and written last by the entrypoint or the init file that sorts last; neither, or a later file without it, is a gap; memory-held data and data loaded from elsewhere are exempt.
#[test]
fn a_seeded_service_with_a_gap_in_its_marker_is_named() {
    let compose = "services:\n  ok:\n    volumes:\n      - ./a.sql:/docker-entrypoint-initdb.d/01-a.sql:ro\n      - ./seed.sql:/docker-entrypoint-initdb.d/seed.sql:ro\n    healthcheck:\n      test: [\"CMD-SHELL\", \"probe rivet_seeded\"]\n  \
        unchecked:\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/seed.sql:ro\n    healthcheck:\n      test: [\"CMD-SHELL\", \"ping\"]\n  \
        not_last:\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/00-seed.sql:ro\n      - ./a.sql:/docker-entrypoint-initdb.d/01-a.sql:ro\n    healthcheck:\n      test: [\"CMD-SHELL\", \"probe rivet_seeded\"]\n  \
        entry:\n    entrypoint: [\"bash\", \"-c\", \"touch /x/.rivet-seeded\"]\n    healthcheck:\n      test: [\"CMD-SHELL\", \"test -f /x/.rivet-seeded\"]\n  \
        memory:\n    tmpfs: [\"/data/db\"]\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/seed.sql:ro\n    healthcheck:\n      test: [\"CMD-SHELL\", \"ping\"]\n  \
        loaded_elsewhere:\n    healthcheck:\n      test: [\"CMD-SHELL\", \"ping\"]\n";
    let read = |source: &str| match source {
        "./seed.sql" => {
            "INSERT INTO t VALUES (1);\nCOMMENT ON TABLE t IS 'rivet_seeded';\n\n".to_string()
        }
        _ => "INSERT INTO u VALUES (1);\n".to_string(),
    };
    let services = read_services(compose, "c.yaml");
    let gap = |n: &str| {
        marker_gap(
            services.iter().find(|s| s.name == n).expect("service"),
            &read,
        )
    };
    assert_eq!(gap("ok"), None);
    assert!(gap("unchecked").is_some_and(|w| w.contains("healthcheck")));
    assert!(gap("not_last").is_some_and(|w| w.contains("last file")));
    assert_eq!(gap("entry"), None);
    assert_eq!(gap("memory"), None);
    assert_eq!(gap("loaded_elsewhere"), None);
}
