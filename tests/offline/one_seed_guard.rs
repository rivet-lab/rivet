//! ADR-0043 H14 step 2, one seed per engine: three counts, each zero, of the seed files and stand entries that are not the one seed.

use super::stand::{
    ComposeService, Entry, Loader, Mount, Seed, Stand, Subject, read_services, stand, tracked_paths,
};
use regex::Regex;
use rivet::config::SourceType;
use serde::Deserialize;
use serde_yaml_ng::Value;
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
        .filter_map(|c| normalized(&dir.join(c.get(1)?.as_str())))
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

/// The last non-blank line of a text.
fn last_line(text: &str) -> &str {
    text.lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or_default()
}

const REGISTRY: &str = include_str!("../../dev/stand/registry.yaml");

/// Where a form's seeded marker is written: the exact last line of the last seed file, or the one shared entrypoint script a container mounts and runs.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Via {
    LastFile(String),
    Entrypoint { script: String, target: String },
}

/// One form's seeded marker: the engine it belongs to, how it is written, the database or the file it names.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    engine: String,
    #[serde(with = "serde_yaml_ng::with::singleton_map")]
    via: Via,
    file: Option<String>,
    database: Option<String>,
}

/// The healthcheck timing of one seeded-health anchor.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Timing {
    interval: String,
    timeout: String,
    retries: u32,
    start_period: String,
}

/// One seeded-health anchor `x-<key>-seeded-health`: the marker form it probes, the commands that must hold before the probe, the arguments its engine's probe takes and its timing.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Health {
    marker: String,
    #[serde(default)]
    steps: Vec<String>,
    #[serde(default)]
    args: BTreeMap<String, String>,
    #[serde(default)]
    replica: bool,
    timing: Timing,
}

/// A section of `dev/stand/registry.yaml` read as rows by name.
fn registry_rows<T: serde::de::DeserializeOwned>(section: &str) -> BTreeMap<String, T> {
    let registry: Value = serde_yaml_ng::from_str(REGISTRY).expect("the registry parses");
    serde_yaml_ng::from_value(registry[section].clone()).expect("the registry rows parse")
}

/// The seeded markers of the registry, by form.
fn markers() -> &'static BTreeMap<String, Marker> {
    static ROWS: LazyLock<BTreeMap<String, Marker>> =
        LazyLock::new(|| registry_rows("seeded_marker"));
    &ROWS
}

/// The seeded-health rows of the registry, by anchor key.
fn healths() -> &'static BTreeMap<String, Health> {
    static ROWS: LazyLock<BTreeMap<String, Health>> =
        LazyLock::new(|| registry_rows("seeded_health"));
    &ROWS
}

/// The marker probe of each engine, with `@name@` where a row's argument goes.
fn probes() -> &'static BTreeMap<String, String> {
    static ROWS: LazyLock<BTreeMap<String, String>> =
        LazyLock::new(|| registry_rows("seeded_probe"));
    &ROWS
}

/// The token every marker carries.
fn token() -> &'static str {
    static TOKEN: LazyLock<String> = LazyLock::new(|| {
        let registry: Value = serde_yaml_ng::from_str(REGISTRY).expect("the registry parses");
        registry["seeded_token"]
            .as_str()
            .expect("the registry names its seeded token")
            .to_string()
    });
    &TOKEN
}

/// The key of an anchor named `x-<key>-seeded-health`.
fn anchor_key(anchor: &str) -> Option<&str> {
    anchor.strip_prefix("x-")?.strip_suffix("-seeded-health")
}

/// The healthchecks a compose text names `x-<key>-seeded-health`, by anchor name, with merges applied.
fn health_anchors(text: &str) -> BTreeMap<String, Value> {
    let mut doc: Value = serde_yaml_ng::from_str(text).expect("a stand compose file parses");
    doc.apply_merge().expect("a stand compose file merges");
    doc.as_mapping()
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| {
            let name = key.as_str()?;
            anchor_key(name)?;
            Some((name.to_string(), value.clone()))
        })
        .collect()
}

/// The first thing outside quotes and `$(...)` that a command built only of `&&` and `|` may not hold: another operator, a comment, an escape, a bare parenthesis, an unbalanced quote or `exit`.
fn shell_gap(test: &str) -> Option<String> {
    let chars: Vec<char> = test.chars().collect();
    let (mut quote, mut depth, mut top) = (None::<char>, 0usize, String::new());
    let mut at = 0;
    while let Some(&c) = chars.get(at) {
        let next = chars.get(at + 1).copied();
        match (quote, c) {
            (Some('"'), '\\') => at += 1,
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '$') if next == Some('(') => {
                depth += 1;
                at += 1;
            }
            (None, '(') if depth > 0 => depth += 1,
            (None, ')') if depth > 0 => depth -= 1,
            (None, _) if depth > 0 => {}
            (None, '&') if next == Some('&') => {
                top.push(' ');
                at += 1;
            }
            (None, '|') if next == Some('|') => return Some("`||`".to_string()),
            (None, '|') => top.push(' '),
            (None, '&' | ';' | '#' | '`' | '(' | ')' | '\\' | '\n') => {
                return Some(format!("{c:?} outside quotes"));
            }
            (None, _) => top.push(c),
        }
        at += 1;
    }
    if quote.is_some() {
        return Some("an unbalanced quote".to_string());
    }
    if depth > 0 {
        return Some("an unclosed `$(`".to_string());
    }
    top.split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|word| word == "exit")
        .then(|| "`exit`".to_string())
}

/// The marker probe of a row's engine with the row's arguments, the token and the marker file filled in.
fn rendered_probe(health: &Health) -> Result<String, String> {
    static PLACEHOLDER: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("@[a-z]+@").expect("the placeholder regex compiles"));
    let marker = markers()
        .get(&health.marker)
        .ok_or("it names no marker form")?;
    let mut probe = probes()
        .get(&marker.engine)
        .ok_or("its engine has no seeded_probe")?
        .clone();
    let mut values: Vec<(&str, &str)> = vec![("token", token())];
    values.extend(marker.file.as_deref().map(|file| ("file", file)));
    values.extend(health.args.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    for (name, value) in values {
        probe = probe.replace(&format!("@{name}@"), value);
    }
    match PLACEHOLDER.find(&probe) {
        Some(left) => Err(format!("the probe still holds {}", left.as_str())),
        None => Ok(probe),
    }
}

/// The command a seeded-health row derives: its steps, then its rendered probe, joined by `&&` so the probe is the last and only command that decides.
fn derived_test(health: &Health) -> Result<String, String> {
    let probe = rendered_probe(health)?;
    let test = health
        .steps
        .iter()
        .chain([&probe])
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" && ");
    shell_gap(&test).map_or(Ok(test), |op| Err(format!("its command holds {op}")))
}

/// The whole healthcheck mapping a seeded-health row derives: the shell command and the four timing keys, nothing else.
fn derived_spec(health: &Health) -> Result<Value, String> {
    let timing = &health.timing;
    let mut spec = serde_yaml_ng::Mapping::new();
    spec.insert(
        "test".into(),
        Value::Sequence(vec!["CMD-SHELL".into(), derived_test(health)?.into()]),
    );
    spec.insert("interval".into(), timing.interval.as_str().into());
    spec.insert("timeout".into(), timing.timeout.as_str().into());
    spec.insert("retries".into(), timing.retries.into());
    spec.insert("start_period".into(), timing.start_period.as_str().into());
    Ok(Value::Mapping(spec))
}

/// Every anchor of a compose file, as `file:anchor: reason`, whose whole mapping is not the one the registry row of its key derives.
fn anchor_gaps(file: &str, anchors: &BTreeMap<String, Value>) -> Vec<String> {
    anchors
        .iter()
        .filter_map(|(name, spec)| {
            let Some(health) = anchor_key(name).and_then(|key| healths().get(key)) else {
                return Some(format!(
                    "{file}:{name}: names no row of seeded_health in dev/stand/registry.yaml"
                ));
            };
            match derived_spec(health) {
                Err(why) => Some(format!("{file}:{name}: its registry row derives no command: {why}")),
                Ok(want) => (want != *spec).then(|| {
                    format!("{file}:{name}: its mapping is not the one seeded_health derives for it: {want:?}")
                }),
            }
        })
        .collect()
}

/// What a seeded service is graded against: its compose file's anchors, its engine, the seed files its entry names and a reader of the file a mount names.
struct Site<'a> {
    svc: &'a ComposeService,
    anchors: &'a BTreeMap<String, Value>,
    engine: SourceType,
    seeds: &'a BTreeSet<String>,
    dir: &'a Path,
    read_last: &'a dyn Fn(&str) -> String,
}

impl Site<'_> {
    /// The row and marker of the anchor the service's healthcheck is, `None` when it is no seeded-health anchor of its engine.
    fn health(&self) -> Option<(&'static Health, &'static Marker)> {
        let spec = self.svc.healthcheck_spec.as_ref()?;
        self.anchors
            .iter()
            .filter(|(_, anchor)| *anchor == spec)
            .filter_map(|(name, _)| healths().get(anchor_key(name)?))
            .filter_map(|health| Some((health, markers().get(&health.marker)?)))
            .find(|(_, marker)| marker.engine == self.engine.label())
    }

    /// The marker of the anchor the service's healthcheck is.
    fn marker(&self) -> Option<&'static Marker> {
        self.health().map(|(_, marker)| marker)
    }

    /// The service's mounts of the entry's seed files, each with the repo path it mounts.
    fn seed_mounts(&self) -> Vec<(&Mount, String)> {
        self.svc
            .mounts
            .iter()
            .filter_map(|m| Some((m, normalized(&self.dir.join(&m.source))?)))
            .filter(|(_, path)| self.seeds.contains(path))
            .collect()
    }

    /// The mount whose file the seed ends with: the one the image's init hook runs last, else the last seed mount.
    fn last_mount(&self) -> Option<&Mount> {
        self.svc.last_init_mount().or_else(|| {
            self.seed_mounts()
                .into_iter()
                .map(|(m, _)| m)
                .max_by(|a, b| a.target.cmp(&b.target))
        })
    }

    /// Whether the server reads a seed mount: the image's init hook, or a path the entrypoint names.
    fn read_by_server(&self, mount: &Mount) -> bool {
        let entrypoint = self.svc.entrypoint.as_deref().unwrap_or_default();
        mount.is_init() || entrypoint.contains(&mount.target)
    }

    /// Why the marker is not written as the last step of the seed, `None` when it is.
    fn writer_gap(&self, root: &Path, via: &Via) -> Option<String> {
        match via {
            Via::LastFile(line) => {
                let last = self.last_mount()?;
                let text = (self.read_last)(&last.source);
                (last_line(&text).trim() != line).then(|| {
                    format!(
                        "its last seed file {} does not end with `{line}`",
                        last.source
                    )
                })
            }
            Via::Entrypoint { script, target } => {
                let mounted = self.svc.mounts.iter().any(|m| {
                    m.target == *target
                        && normalized(&self.dir.join(&m.source)).as_deref() == Some(script)
                });
                let runs = self.svc.entrypoint.as_deref() == Some(&format!("bash {target}"));
                (!(mounted && runs && root.join(script).is_file())).then(|| {
                    format!("its entrypoint is not `bash {target}` with {script} mounted there")
                })
            }
        }
    }

    /// The init mounts whose target file name leaves `[0-9a-z_.-]`, which the image's locale-sorted glob would order unpredictably.
    fn unsortable_targets(&self) -> Vec<&str> {
        self.svc
            .init_mounts()
            .filter(|m| !sortable(m.target.rsplit('/').next().unwrap_or_default()))
            .map(|m| m.target.as_str())
            .collect()
    }

    /// The files inside a seed directory a mount names whose file name leaves `[0-9a-z_.-]`.
    fn unsortable_members(&self, root: &Path) -> Vec<String> {
        self.seed_mounts()
            .into_iter()
            .filter_map(|(_, path)| std::fs::read_dir(root.join(path)).ok())
            .flat_map(|dir| dir.filter_map(|e| e.ok()?.file_name().into_string().ok()))
            .filter(|name| !sortable(name))
            .collect()
    }
}

/// Whether a file name holds only `[0-9a-z_.-]`, which sorts the same under any locale.
fn sortable(name: &str) -> bool {
    name.chars()
        .all(|c| matches!(c, '0'..='9' | 'a'..='z' | '_' | '.' | '-'))
}

/// Why a service the container's own first boot seeds can come up healthy on a data directory a failed first boot left part-loaded, `None` when it cannot: it mounts every seed file of its entry where the server reads it, the init mounts sort by a fixed rule and the seed ends by writing the marker.
fn init_gap(site: &Site, root: &Path, marker: &Marker) -> Option<String> {
    let mounts = site.seed_mounts();
    let mounted: BTreeSet<&str> = mounts.iter().map(|(_, path)| path.as_str()).collect();
    if let Some(missing) = site.seeds.iter().find(|s| !mounted.contains(s.as_str())) {
        return Some(format!("it does not mount the seed file {missing}"));
    }
    if let Some(name) = site.unsortable_targets().first() {
        return Some(format!(
            "its init mount {name} has a name outside [0-9a-z_.-]"
        ));
    }
    if let Some(name) = site.unsortable_members(root).first() {
        return Some(format!(
            "its seed directory holds {name}, a name outside [0-9a-z_.-]"
        ));
    }
    if let Some((unread, _)) = mounts.iter().find(|(m, _)| !site.read_by_server(m)) {
        return Some(format!(
            "its seed mount {} is where its server reads nothing",
            unread.target
        ));
    }
    site.writer_gap(root, &marker.via)
}

/// Why a service another loader fills is still seeded by its own first boot, `None` when it is not: it mounts no init directory and runs no shared seed script.
fn self_seeding(svc: &ComposeService) -> Option<String> {
    if svc.init_mounts().next().is_some() {
        return Some("it mounts an init directory, so its own first boot seeds it".to_string());
    }
    let entrypoint = svc.entrypoint.as_deref().unwrap_or_default();
    markers()
        .values()
        .filter_map(|m| match &m.via {
            Via::Entrypoint { target, .. } => Some(target.as_str()),
            Via::LastFile(_) => None,
        })
        .any(|target| entrypoint.contains(target))
        .then(|| "its entrypoint runs the shared seed script".to_string())
}

/// The one entrypoint a standby may have, as the stand reader renders it, with `{primary}` the seeded primary it replicates from.
const STANDBY_ENTRYPOINT: &str = r#"bash -c set -e
if [ ! -s "$$PGDATA/PG_VERSION" ]; then
until pg_basebackup -h {primary} -p 5432 -U ${RIVET_POSTGRES_USER:-rivet} -D "$$PGDATA" -Fp -Xs -R -P; do
echo "waiting for primary to accept replication..."; sleep 2
done
fi
exec docker-entrypoint.sh postgres -c wal_level=logical"#;

/// The one environment a standby may have.
const STANDBY_ENVIRONMENT: [&str; 1] = ["PGPASSWORD=${RIVET_POSTGRES_PASSWORD:-rivet}"];

/// The one runtime setting a standby may have, by key.
const STANDBY_SETTINGS: [(&str, &str); 1] = [("user", "postgres")];

/// The non-blank lines of a text, each trimmed.
fn trimmed_lines(text: &str) -> Vec<&str> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect()
}

/// Whether a service's entrypoint, environment, volumes and settings are, line for line, the canonical standby of `primary`.
fn is_standby_of(svc: &ComposeService, primary: &str) -> bool {
    let canonical = STANDBY_ENTRYPOINT.replace("{primary}", primary);
    svc.entrypoint
        .as_deref()
        .is_some_and(|text| trimmed_lines(text) == trimmed_lines(&canonical))
        && svc.environment == STANDBY_ENVIRONMENT
        && svc.mounts.is_empty()
        && svc.settings
            == STANDBY_SETTINGS
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
}

/// Why a seeded service's compose keys are not all read by the stand reader, `None` when every key is.
fn unread_gap(svc: &ComposeService) -> Option<String> {
    (!svc.unread.is_empty()).then(|| {
        format!(
            "its compose keys {:?} are not read by the stand reader, so nothing grades what they change",
            svc.unread
        )
    })
}

/// Why a standby's rows are not the ones a seeded primary holds, `None` when it is no self-seeding service, keeps no command and its entrypoint and environment are exactly the canonical standby of one service it waits healthy on that the container's own first boot seeds, of the same engine and file list.
fn replication_gap(stand: &Stand, entry: &Entry, svc: &ComposeService) -> Option<String> {
    let Seed::Files { files, .. } = &entry.seed else {
        return None;
    };
    if let Some(why) = self_seeding(svc) {
        return Some(why);
    }
    if svc.command.is_some() {
        return Some(
            "it overrides its command, so the entrypoint is not what loads it".to_string(),
        );
    }
    let seeded_by_init = |other: &Entry| {
        other.file == entry.file
            && other.subject == entry.subject
            && svc.healthy_after.contains(&other.service)
            && is_standby_of(svc, &other.service)
            && matches!(&other.seed, Seed::Files { files: f, loaded_by: Loader::Init, .. } if f == files)
    };
    (!stand.entries().iter().any(seeded_by_init)).then(|| {
        "its entrypoint and environment are not the canonical standby of a seeded primary of the same engine and seed files that it waits healthy on"
            .to_string()
    })
}

/// The last line a setup script runs to write a form's marker file in every container it built.
fn setup_line(marker: &Marker) -> Option<String> {
    marker
        .file
        .as_ref()
        .map(|file| format!(r#"for c in "$P" "$S"; do docker exec "$c" touch {file}; done"#))
}

/// The container names a setup script's last line touches the marker in: each `"$VAR"` of the line resolved by its `VAR=value` assignment in the script.
fn touched_containers(text: &str) -> Vec<String> {
    static VAR: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#""\$([A-Za-z_]+)""#).expect("variable regex"));
    let last = last_line(text);
    let assigned = |var: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{var}=")))
            .map(str::to_string)
    };
    VAR.captures_iter(last)
        .filter_map(|c| assigned(c.get(1)?.as_str()))
        .collect()
}

/// Why a setup script's rows are not marked, `None` when the service keeps its image's entrypoint, command and init hook, the container the script touches the marker in is exactly the service's, and the tracked script's last line is the marker form's.
fn setup_gap(
    root: &Path,
    entry: &Entry,
    svc: &ComposeService,
    script: &str,
    marker: &Marker,
) -> Option<String> {
    if let Some(why) = self_seeding(svc) {
        return Some(why);
    }
    if svc.entrypoint.is_some() || svc.command.is_some() {
        return Some(
            "it overrides its entrypoint or command, so the script is not what loads it"
                .to_string(),
        );
    }
    let Some(line) = setup_line(marker) else {
        return Some("its form names no marker `file` for a setup script".to_string());
    };
    let text = std::fs::read_to_string(root.join(script)).unwrap_or_default();
    let name = entry
        .container
        .strip_prefix(&format!("{}-", entry.project))
        .unwrap_or(&entry.container);
    if !touched_containers(&text).contains(&format!("$PROJECT-{name}")) {
        return Some(format!(
            "its script {script} does not touch the marker in the container {name} of project {}",
            entry.project
        ));
    }
    (last_line(&text).trim() != line)
        .then(|| format!("its script {script} does not end with `{line}`"))
}

/// The repo path a path names with `.` and `..` resolved and no trailing slash.
fn normalized(path: &Path) -> Option<String> {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => out.push(part),
        }
    }
    out.to_str().map(str::to_owned)
}

/// The text of the file a mount source names, the last file by name when it is a directory.
fn last_text(root: &Path, source: &str) -> String {
    let path = root.join(source);
    let file = if path.is_dir() {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&path)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        files.sort();
        files.pop().unwrap_or(path)
    } else {
        path
    };
    std::fs::read_to_string(file).unwrap_or_default()
}

/// Every file a seed path names: itself, or the files of the directory it names.
fn seed_file_texts(root: &Path, source: &str) -> Vec<(String, String)> {
    let path = root.join(source);
    let files: Vec<PathBuf> = if path.is_dir() {
        std::fs::read_dir(&path)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect()
    } else {
        vec![path]
    };
    files
        .into_iter()
        .filter_map(|f| {
            let text = std::fs::read_to_string(&f).ok()?;
            Some((
                f.strip_prefix(root).unwrap_or(&f).display().to_string(),
                text,
            ))
        })
        .collect()
}

/// The seed texts, as `file: reason`, that turn their own failure into success: a client set to go on after an error.
fn forgiving_seeds(files: &[(String, String)]) -> Vec<String> {
    static FORGIVING: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)\bON_ERROR_STOP[ \t]*=?[ \t]*(?:off|0|false|no|f|n)\b|\\unset\s+ON_ERROR_STOP\b|\bWHENEVER\s+SQLERROR\s+CONTINUE\b|:on\s+error\s+ignore\b",
        )
            .expect("the forgiving-seed regex compiles")
    });
    files
        .iter()
        .filter(|(_, text)| FORGIVING.is_match(text))
        .map(|(file, _)| format!("{file}: the seed goes on after an error"))
        .collect()
}

/// Every anchor that is no registry row's command, every seeded service, as `file:service: reason`, that can come up healthy on a part-loaded data directory, every service mounting an init directory that has no stand entry, and every seed that goes on after an error.
fn unmarked(root: &Path, stand: &Stand) -> Vec<String> {
    let files = stand_files(root, stand);
    let anchors: BTreeMap<&str, BTreeMap<String, Value>> = files
        .iter()
        .filter_map(|(file, _)| {
            let text = std::fs::read_to_string(root.join(file)).ok()?;
            Some((file.as_str(), health_anchors(&text)))
        })
        .collect();
    let mut out: Vec<String> = anchors
        .iter()
        .flat_map(|(file, found)| anchor_gaps(file, found))
        .collect();
    out.extend(
        healths()
            .keys()
            .filter(|key| {
                !anchors
                    .values()
                    .flat_map(BTreeMap::keys)
                    .any(|name| anchor_key(name) == Some(key.as_str()))
            })
            .map(|key| format!("seeded_health:{key}: no stand compose file holds its anchor")),
    );
    for (file, services) in &files {
        out.extend(
            services
                .iter()
                .filter(|s| s.init_mounts().next().is_some())
                .filter(|s| {
                    !stand
                        .entries()
                        .iter()
                        .any(|e| e.file == *file && e.service == s.name)
                })
                .map(|s| {
                    format!(
                        "{file}:{}: it mounts an init directory and has no x-stand entry",
                        s.name
                    )
                }),
        );
    }
    for (file, services) in &files {
        for e in stand.entries().iter().filter(|e| {
            e.file == *file
                && (e.source
                    || matches!(
                        &e.seed,
                        Seed::Files {
                            loaded_by: Loader::Replication,
                            ..
                        }
                    ))
        }) {
            out.extend(
                services
                    .iter()
                    .find(|s| s.name == e.service)
                    .and_then(unread_gap)
                    .map(|why| format!("{file}:{}: {why}", e.service)),
            );
        }
    }
    for e in stand.entries().iter().filter(|e| e.role.holds_rows()) {
        let (
            Seed::Files {
                files: seeds,
                loaded_by,
                script,
                ..
            },
            Subject::Engine(engine),
        ) = (&e.seed, e.subject)
        else {
            continue;
        };
        let texts: Vec<(String, String)> = seeds
            .iter()
            .flat_map(|s| seed_file_texts(root, s))
            .collect();
        out.extend(
            forgiving_seeds(&texts)
                .into_iter()
                .map(|why| format!("{}:{}: {why}", e.file, e.service)),
        );
        let dir = Path::new(&e.file).parent().unwrap_or(Path::new(""));
        let svc = files
            .iter()
            .filter(|(file, _)| *file == e.file)
            .flat_map(|(_, services)| services)
            .find(|s| s.name == e.service);
        let seeds: BTreeSet<String> = seeds
            .iter()
            .filter_map(|s| normalized(Path::new(s)))
            .collect();
        let read =
            |source: &str| last_text(root, &normalized(&dir.join(source)).unwrap_or_default());
        let site = svc
            .zip(anchors.get(e.file.as_str()))
            .map(|(svc, anchors)| Site {
                svc,
                anchors,
                engine,
                seeds: &seeds,
                dir,
                read_last: &read,
            });
        let gap = match (&site, svc) {
            (Some(site), Some(svc)) => site.health().map_or_else(
                || Some("its healthcheck is not a seeded-health anchor of its engine".to_string()),
                |(health, marker)| {
                    if health.replica != matches!(loaded_by, Loader::Replication) {
                        return Some(
                            "its healthcheck is a replica row of seeded_health exactly when its loader is replication"
                                .to_string(),
                        );
                    }
                    match (loaded_by, script) {
                        (Loader::Init, _) => init_gap(site, root, marker),
                        (Loader::Replication, _) => replication_gap(stand, e, svc),
                        (Loader::SetupScript, Some(script)) => {
                            setup_gap(root, e, svc, script, marker)
                        }
                        (Loader::SetupScript, None) => Some("it names no setup script".to_string()),
                    }
                },
            ),
            _ => Some("the compose file does not hold the service".to_string()),
        };
        out.extend(gap.map(|why| format!("{}:{}: {why}", e.file, e.service)));
    }
    out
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

/// Every seeded service must come up healthy only through its engine's seeded-health anchor, whose command is the registry's, and write its marker as the last step of its seed; an entry another loader fills still carries the anchor, and its loader is checked by type.
#[test]
fn every_seeded_service_requires_its_seeded_marker() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    assert_eq!(unmarked(root, stand()), Vec::<String>::new());
}

/// Every row of the registry's `seeded_marker` names an engine and is probed by a `seeded_health` row, every `seeded_health` row names a marker, and a form that names a database writes its line there.
#[test]
fn every_marker_form_names_an_engine_and_a_probe() {
    for (form, marker) in markers() {
        assert!(
            SourceType::ALL.iter().any(|e| e.label() == marker.engine),
            "{form} names no engine"
        );
        assert!(
            healths().values().any(|h| h.marker == *form),
            "{form} has no seeded_health row"
        );
        match (&marker.via, &marker.database, &marker.file) {
            (Via::LastFile(line), db, None) => {
                assert!(
                    line.contains(token()),
                    "{form}: the line does not name the token"
                );
                if let Some(db) = db {
                    assert!(
                        line.contains(db.as_str()),
                        "{form}: the line does not name {db}"
                    );
                }
            }
            (Via::Entrypoint { script, .. }, None, Some(file)) => {
                let text =
                    std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(script))
                        .expect("the shared seed script exists");
                assert!(
                    text.contains(file.as_str()),
                    "{form}: {script} does not name {file}"
                );
            }
            _ => panic!("{form}: a line form names no file, an entrypoint form names one"),
        }
    }
    let poison: BTreeMap<String, BTreeMap<String, String>> = registry_rows("seed_poison");
    for marker in markers().values() {
        let row = poison.get(&marker.engine);
        assert!(
            row.is_some_and(|r| r.contains_key("fail") && r.contains_key("stall")),
            "{} has no seed_poison row with fail and stall",
            marker.engine
        );
    }
    for (key, health) in healths() {
        assert!(
            markers().contains_key(&health.marker),
            "{key} names no marker"
        );
    }
}

fn gap_of(
    compose: &str,
    service: &str,
    engine: SourceType,
    seed: &str,
    seed_text: &str,
) -> Option<String> {
    let anchors = health_anchors(compose);
    let svc = read_services(compose, "c.yaml")
        .into_iter()
        .find(|s| s.name == service)
        .expect("fixture service");
    let seeds = BTreeSet::from([seed.to_string()]);
    let read = |source: &str| {
        if source.trim_start_matches("./") == seed {
            seed_text
        } else {
            "SELECT 1;\n"
        }
        .to_string()
    };
    let site = Site {
        svc: &svc,
        anchors: &anchors,
        engine,
        seeds: &seeds,
        dir: Path::new(""),
        read_last: &read,
    };
    site.marker().map_or_else(
        || Some("its healthcheck is not a seeded-health anchor of its engine".to_string()),
        |marker| init_gap(&site, Path::new(env!("CARGO_MANIFEST_DIR")), marker),
    )
}

/// A compose text holding the anchor a registry row derives for `key`, after `edit` has changed its mapping.
fn health_with(key: &str, edit: impl Fn(&mut serde_yaml_ng::Mapping)) -> String {
    let Value::Mapping(mut spec) = derived_spec(&healths()[key]).expect("the row derives") else {
        panic!("a spec is a mapping");
    };
    edit(&mut spec);
    let name = format!("x-{key}-seeded-health");
    let text = serde_yaml_ng::to_string(&BTreeMap::from([(name.as_str(), Value::Mapping(spec))]))
        .expect("the anchor serializes");
    text.replacen(&format!("{name}:"), &format!("{name}: &h"), 1)
}

fn health_of(key: &str) -> String {
    health_with(key, |_| {})
}

const PG_SEED: &str = "INSERT INTO t VALUES (1);\nCOMMENT ON TABLE users IS 'rivet_seeded';\n\n";

fn pg(service: &str) -> String {
    format!("{}services:\n{service}", health_of("postgres"))
}

/// Postgres and the other init-hook engines: the anchor is the healthcheck, every seed file is mounted where the server reads it, the seed ends with the marker line, and no compose text lifts any of it.
#[test]
fn a_seeded_service_with_a_gap_in_its_marker_is_named() {
    let ok = "  s:\n    image: postgres\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/99-seed.sql:ro\n    healthcheck: *h\n";
    let gap =
        |compose: String, text: &str| gap_of(&compose, "s", SourceType::Postgres, "seed.sql", text);
    assert_eq!(gap(pg(ok), PG_SEED), None);
    let own = |test: &str| {
        ok.replace(
            "healthcheck: *h",
            &format!("healthcheck:\n      test: [\"CMD-SHELL\", \"{test}\"]"),
        )
    };
    assert!(
        gap(pg(&own("pg_isready")), PG_SEED)
            .is_some_and(|w| w.contains("not a seeded-health anchor"))
    );
    let tmpfs = ok.replace("    volumes:", "    tmpfs: [/tmp]\n    volumes:");
    assert_eq!(gap(pg(&tmpfs), PG_SEED), None);
    let comment = format!("{PG_SEED}-- rivet_seeded\n");
    assert!(gap(pg(ok), &comment).is_some_and(|w| w.contains("does not end with")));
    let after = format!("{PG_SEED}SELECT 1;\n");
    assert!(gap(pg(ok), &after).is_some_and(|w| w.contains("does not end with")));
    let moved = ok.replace(
        "/docker-entrypoint-initdb.d/99-seed.sql",
        "/elsewhere/seed.sql",
    );
    assert!(gap(pg(&moved), PG_SEED).is_some_and(|w| w.contains("reads nothing")));
    let unmounted = "  s:\n    image: postgres\n    healthcheck: *h\n";
    assert!(gap(pg(unmounted), PG_SEED).is_some_and(|w| w.contains("does not mount")));
    let later = format!(
        "{}      - ./b.sql:/docker-entrypoint-initdb.d/99-b.sql:ro\n    healthcheck: *h\n",
        ok.replace("99-seed", "00-seed")
            .replace("    healthcheck: *h\n", "")
    );
    assert!(gap(pg(&later), PG_SEED).is_some_and(|w| w.contains("does not end with")));
    let named = ok.replace("99-seed.sql", "99-Seed.sql");
    assert!(gap(pg(&named), PG_SEED).is_some_and(|w| w.contains("outside [0-9a-z_.-]")));
    let spaced = ok.replace("99-seed.sql", "99 seed.sql");
    assert!(gap(pg(&spaced), PG_SEED).is_some_and(|w| w.contains("outside [0-9a-z_.-]")));
}

/// An anchor is the whole mapping its registry row derives: any appended or prepended step, any other timing, a missing key or an extra key such as `disable` is named, and a row that derives a `||`, a `;` or an `exit` is refused.
#[test]
fn an_anchor_other_than_the_registry_mapping_is_named() {
    let gaps = |edit: &dyn Fn(&mut serde_yaml_ng::Mapping)| {
        anchor_gaps("c.yaml", &health_anchors(&health_with("postgres", edit)))
    };
    assert!(gaps(&|_| {}).is_empty());
    let test = |tail: &'static str| {
        move |m: &mut serde_yaml_ng::Mapping| {
            let Some(Value::Sequence(parts)) = m.get_mut("test") else {
                panic!("a test is a sequence");
            };
            let text = parts[1].as_str().unwrap_or_default().to_string();
            parts[1] = format!("{text}{tail}").into();
        }
    };
    for tail in [
        " || true",
        "; true",
        " && true",
        " || exit 0",
        "\ntrue",
        " # x",
    ] {
        assert_eq!(gaps(&test(tail)).len(), 1, "{tail:?}");
    }
    let set = |key: &'static str, value: Value| {
        move |m: &mut serde_yaml_ng::Mapping| {
            m.insert(key.into(), value.clone());
        }
    };
    assert_eq!(gaps(&set("disable", true.into())).len(), 1);
    assert_eq!(gaps(&set("retries", 1.into())).len(), 1);
    assert_eq!(gaps(&set("start_period", "1s".into())).len(), 1);
    assert_eq!(gaps(&set("start_interval", "1s".into())).len(), 1);
    assert_eq!(gaps(&|m| drop(m.remove("timeout"))).len(), 1);
    assert_eq!(
        gaps(&set("test", Value::Sequence(vec!["NONE".into()]))).len(),
        1
    );
    let unknown = "x-redis-seeded-health: &r\n  test: [\"CMD-SHELL\", \"rivet_seeded\"]\n";
    assert!(anchor_gaps("c.yaml", &health_anchors(unknown))[0].contains("names no row"));
}

/// Every `seeded_health` row derives a command whose last and only deciding step is its engine's probe, and a step or an argument that holds anything but `&&` and `|` outside quotes and `$(...)` is refused.
#[test]
fn every_seeded_health_row_derives_a_command_ending_in_its_probe() {
    for (key, health) in healths() {
        let test = derived_test(health).unwrap_or_else(|why| panic!("{key}: {why}"));
        let probe = rendered_probe(health).unwrap_or_else(|why| panic!("{key}: {why}"));
        assert!(
            test.ends_with(&probe),
            "{key}: the probe is not last in {test}"
        );
        let file = markers()[&health.marker].file.clone();
        assert!(
            probe.contains(token()) || file.is_some_and(|f| probe.contains(f.as_str())),
            "{key}: the probe reads neither the token nor the marker file"
        );
    }
    let row = |step: &str| Health {
        steps: vec![step.to_string()],
        ..healths()["postgres"].clone()
    };
    for step in [
        "true || exit 0",
        "exit 0",
        "true; true",
        "true\ntrue",
        "a || b",
        "true &",
        "a & b",
        "true # rest",
        "echo 'open",
        "echo \"open",
        "echo $(open",
        "(true)",
        "echo `true`",
        "true \\; true",
    ] {
        assert!(derived_test(&row(step)).is_err(), "{step:?}");
    }
    for step in [
        "cli=$$(command -v a || command -v b)",
        "echo 'a; b || c'",
        "echo \"a; exit\"",
        "echo 'a # b & c'",
        "true | grep -q x",
    ] {
        assert!(derived_test(&row(step)).is_ok(), "{step:?}");
    }
    let open = Health {
        args: BTreeMap::new(),
        ..healths()["postgres"].clone()
    };
    assert!(derived_test(&open).is_err());
}

/// A standby keeps its recovery check beside the marker: its derived command asks `pg_is_in_recovery()` in the same probe that counts the marker.
#[test]
fn the_standby_health_checks_recovery_and_the_marker() {
    let test = derived_test(&healths()["postgres-standby"]).expect("derives");
    assert!(test.contains("pg_is_in_recovery()") && test.contains(token()));
    assert!(
        !derived_test(&healths()["postgres"])
            .expect("derives")
            .contains("recovery")
    );
}

/// A service takes only an anchor of its own engine's form: the MySQL anchor on a PostgreSQL service is no marker.
#[test]
fn an_anchor_of_another_engine_is_not_the_marker_of_a_service() {
    let compose = format!(
        "{}services:\n  s:\n    image: postgres\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/99-seed.sql:ro\n    healthcheck: *h\n",
        health_of("mysql")
    );
    let gap = gap_of(&compose, "s", SourceType::Postgres, "seed.sql", PG_SEED);
    assert!(gap.is_some_and(|w| w.contains("not a seeded-health anchor of its engine")));
}

const MONGO_SEED: &str = "fill();\ndb.getSiblingDB(\"rivet_seeded\").done.replaceOne({_id: 1}, {_id: 1}, {upsert: true});\n";

/// A mongos has no init hook: its entrypoint names the seed path it runs, and the marker check it carries is the anchor, not its own.
#[test]
fn a_router_that_runs_its_seed_by_entrypoint_keeps_its_marker() {
    let router = |entry: &str, health: &str| {
        let compose = format!(
            "{}services:\n  r:\n    image: mongo\n    entrypoint: [\"bash\", \"-c\", \"{entry}\"]\n    volumes:\n      - ./seed.js:/seed/mongo.js:ro\n    healthcheck: {health}\n",
            health_of("mongo-shard")
        );
        gap_of(&compose, "r", SourceType::Mongo, "seed.js", MONGO_SEED)
    };
    assert_eq!(router("run /seed/mongo.js", "*h"), None);
    assert!(router("run /seed/other.js", "*h").is_some_and(|w| w.contains("reads nothing")));
    let dropped = "{test: [\"CMD-SHELL\", \"cli=mongosh; $$cli --eval 'quit(0)'\"]}";
    assert!(
        router("run /seed/mongo.js", dropped)
            .is_some_and(|w| w.contains("not a seeded-health anchor"))
    );
}

/// SQL Server's marker is written by the one shared entrypoint script, mounted and run as the container's entrypoint: any inline entrypoint, another script or a missing mount is named.
#[test]
fn an_sql_server_container_runs_the_one_shared_seed_script() {
    let Via::Entrypoint { script, target } = &markers()["mssql"].via else {
        panic!("mssql is written by an entrypoint");
    };
    let site = |entrypoint: &str, source: &str, at: &str| {
        let compose = format!(
            "{}services:\n  m:\n    image: mssql\n    entrypoint: {entrypoint}\n    volumes:\n      - ./seed.sql:/docker-entrypoint-initdb.d/02-seed.sql:ro\n      - {source}:{at}:ro\n    healthcheck: *h\n",
            health_of("mssql")
        );
        gap_of(&compose, "m", SourceType::Mssql, "seed.sql", "SELECT 1;")
    };
    let run = format!("[bash, {target}]");
    assert_eq!(site(&run, script, target), None);
    let inline = "[bash, -c, \"/opt/mssql/bin/sqlservr; touch /var/opt/mssql/.rivet-seeded\"]";
    assert!(site(inline, script, target).is_some_and(|w| w.contains("is not `bash")));
    assert!(site(&run, "other.sh", target).is_some_and(|w| w.contains("is not `bash")));
    assert!(site(&run, script, "/elsewhere.sh").is_some_and(|w| w.contains("is not `bash")));
}

/// The stand entry of a service and its compose service.
fn entry_and_service(name: &str) -> (&'static Entry, ComposeService) {
    let s = stand();
    let entry = s
        .entries()
        .iter()
        .find(|e| e.service == name)
        .expect("the stand holds the entry");
    let svc = stand_files(Path::new(env!("CARGO_MANIFEST_DIR")), s)
        .into_iter()
        .filter(|(file, _)| *file == entry.file)
        .flat_map(|(_, services)| services)
        .find(|v| v.name == name)
        .expect("the compose file holds the service");
    (entry, svc)
}

/// A setup script marks its rows only for a service that keeps its image's entrypoint and has no init mount, when the script names its container and its last line is the form's marker step.
#[test]
fn a_setup_script_ends_with_the_marker_step() {
    let marker = &markers()["mssql"];
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let (entry, svc) = entry_and_service("mssql-ag-primary");
    let script = "dev/mssql-ag/setup.sh";
    assert_eq!(setup_gap(root, entry, &svc, script, marker), None);
    for other in ["dev/mssql/stand-init.sql", "dev/mssql-ag/absent.sh"] {
        assert!(setup_gap(root, entry, &svc, other, marker).is_some());
    }
    assert!(setup_gap(root, entry, &svc, script, &markers()["postgres"]).is_some());
    let (other, _) = entry_and_service("mssql");
    assert!(
        setup_gap(root, other, &svc, script, marker)
            .is_some_and(|w| w.contains("does not touch the marker in the container"))
    );
    let decoy = std::env::temp_dir().join(format!("rivet_r5_{}", std::process::id()));
    std::fs::create_dir_all(decoy.join("dev/mssql-ag")).expect("a temp dir");
    let text = std::fs::read_to_string(root.join(script)).expect("the script");
    let swapped = text.replace("P=$PROJECT-mssql-ag-primary-1", "P=$PROJECT-mssql-decoy-1");
    std::fs::write(
        decoy.join(script),
        format!("echo $PROJECT-mssql-ag-primary-1\n{swapped}"),
    )
    .expect("write the decoy");
    assert!(
        setup_gap(&decoy, entry, &svc, script, marker)
            .is_some_and(|w| w.contains("does not touch the marker in the container")),
        "a script that names the container but touches another is graded by what it touches"
    );
    std::fs::remove_dir_all(&decoy).expect("clean the temp dir");
    let init = ComposeService {
        mounts: vec![Mount {
            source: "./seeds/mssql.sql".to_string(),
            target: "/docker-entrypoint-initdb.d/02-seed.sql".to_string(),
        }],
        ..svc.clone()
    };
    assert!(
        setup_gap(root, entry, &init, script, marker).is_some_and(|w| w.contains("init directory"))
    );
    let shared = ComposeService {
        entrypoint: Some("bash /rivet-seed-entrypoint.bash".to_string()),
        ..svc.clone()
    };
    assert!(
        setup_gap(root, entry, &shared, script, marker)
            .is_some_and(|w| w.contains("shared seed script"))
    );
    let own = ComposeService {
        entrypoint: Some("sleep infinity".to_string()),
        ..svc.clone()
    };
    assert!(
        setup_gap(root, entry, &own, script, marker)
            .is_some_and(|w| w.contains("overrides its entrypoint or command"))
    );
    let command = ComposeService {
        command: Some("sleep infinity".to_string()),
        ..svc.clone()
    };
    assert!(
        setup_gap(root, entry, &command, script, marker)
            .is_some_and(|w| w.contains("overrides its entrypoint or command"))
    );
}

/// A replicated entry is graded by the seeded entry it waits on: with no healthy `depends_on` on an Init entry of its engine and files, it is named.
#[test]
fn a_replica_waits_healthy_on_a_seeded_primary() {
    let s = stand();
    let standby = s
        .entries()
        .iter()
        .find(|e| {
            matches!(
                &e.seed,
                Seed::Files {
                    loaded_by: Loader::Replication,
                    ..
                }
            )
        })
        .expect("the stand holds a replicated entry");
    let svc = stand_files(Path::new(env!("CARGO_MANIFEST_DIR")), s)
        .into_iter()
        .filter(|(file, _)| *file == standby.file)
        .flat_map(|(_, services)| services)
        .find(|v| v.name == standby.service)
        .expect("the standby service");
    assert_eq!(replication_gap(s, standby, &svc), None);
    let none = ComposeService {
        healthy_after: Vec::new(),
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &none).is_some());
    let other = ComposeService {
        healthy_after: vec!["mysql".to_string()],
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &other).is_some());
    let command = ComposeService {
        command: Some("postgres".to_string()),
        ..svc.clone()
    };
    assert!(
        replication_gap(s, standby, &command).is_some_and(|w| w.contains("overrides its command"))
    );
    let canonical = svc
        .entrypoint
        .clone()
        .expect("the standby has an entrypoint");
    assert!(canonical.contains("-h pg-cdc-primary -p 5432"));
    for (from, to) in [
        ("-h pg-cdc-primary", "-h pg-cdc-primary-clone"),
        ("-h pg-cdc-primary", "--host=xpg-cdc-primary"),
        ("-h pg-cdc-primary", "--host pg-cdc-primary"),
        ("-h pg-cdc-primary", "-hpg-cdc-primary"),
        ("-h pg-cdc-primary", "-h pg-cdc-primary -h pg-cdc-elsewhere"),
        ("-R -P;", "-R -P --ho=pg-cdc-elsewhere;"),
        ("-Xs -R -P;", "-Xs -Rh pg-cdc-elsewhere -P;"),
        ("-R -P;", "-R -P --hos pg-cdc-elsewhere;"),
        ("-R -P;", "-R -P --db=hostaddr=10.9.9.9;"),
        ("-R -P;", "-R -P -Rd 'hostaddr = 10.9.9.9';"),
        ("-R -P;", "-R -P -d host=pg-cdc-elsewhere;"),
        ("-R -P;", "-R -P --dbname=postgres://pg-cdc-elsewhere/db;"),
        ("-R -P;", "-R -P -dhost=pg-cdc-elsewhere;"),
        ("-R -P;", "-R -P -d other;"),
        ("-R -P;", "-R -P service=other;"),
        ("-R -P;", "-R -P postgres://pg-cdc-elsewhere/db;"),
        ("-p 5432", "-p 5433"),
        (
            "exec docker-entrypoint.sh",
            "exec true; docker-entrypoint.sh",
        ),
        ("set -e", "set +e"),
    ] {
        assert!(canonical.contains(from), "the standby has no `{from}`");
        let redirected = ComposeService {
            entrypoint: Some(canonical.replacen(from, to, 1)),
            ..svc.clone()
        };
        assert!(
            replication_gap(s, standby, &redirected)
                .is_some_and(|w| w.contains("not the canonical standby")),
            "{from} -> {to}"
        );
    }
    let joined = ComposeService {
        entrypoint: Some(canonical.replace('\n', " ")),
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &joined).is_some());
    for entrypoint in [
        "sleep infinity",
        "pg_basebackup -h pg-cdc-elsewhere -D data; echo pg-cdc-primary",
    ] {
        let unnamed = ComposeService {
            entrypoint: Some(entrypoint.to_string()),
            ..svc.clone()
        };
        assert!(
            replication_gap(s, standby, &unnamed)
                .is_some_and(|w| w.contains("not the canonical standby")),
            "{entrypoint}"
        );
    }
    let kept = ComposeService {
        entrypoint: None,
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &kept).is_some());
    for var in [
        "PGHOSTADDR=10.0.0.9",
        "PGSERVICE=other",
        "PGSERVICEFILE=/x",
        "PRIMARY_HOST=pg-cdc-primary",
        "PGHOST=pg-cdc-elsewhere",
    ] {
        let mut environment = svc.environment.clone();
        environment.push(var.to_string());
        let redirected = ComposeService {
            environment,
            ..svc.clone()
        };
        assert!(
            replication_gap(s, standby, &redirected)
                .is_some_and(|w| w.contains("not the canonical standby")),
            "{var}"
        );
    }
    let bare = ComposeService {
        environment: Vec::new(),
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &bare).is_some());
    for target in ["/var/lib/postgresql/data", "/usr/bin/pg_basebackup"] {
        let mounted = ComposeService {
            mounts: vec![Mount {
                source: "./prefilled".to_string(),
                target: target.to_string(),
            }],
            ..svc.clone()
        };
        assert!(
            replication_gap(s, standby, &mounted)
                .is_some_and(|w| w.contains("not the canonical standby")),
            "{target}"
        );
    }
    for (key, value) in [
        ("restart", "always"),
        ("user", "root"),
        ("tmpfs", "/var/lib/postgresql"),
    ] {
        let mut settings = svc.settings.clone();
        settings.insert(key.to_string(), value.to_string());
        let changed = ComposeService {
            settings,
            ..svc.clone()
        };
        assert!(
            replication_gap(s, standby, &changed)
                .is_some_and(|w| w.contains("not the canonical standby")),
            "{key}"
        );
    }
    assert_eq!(unread_gap(&svc), None);
    let unread = ComposeService {
        unread: vec!["extra_hosts".to_string()],
        ..svc.clone()
    };
    assert!(unread_gap(&unread).is_some_and(|w| w.contains("extra_hosts")));
    let init = ComposeService {
        mounts: vec![Mount {
            source: "./seeds/postgres.sql".to_string(),
            target: "/docker-entrypoint-initdb.d/seed.sql".to_string(),
        }],
        ..svc.clone()
    };
    assert!(replication_gap(s, standby, &init).is_some_and(|w| w.contains("init directory")));
    let shared = ComposeService {
        entrypoint: Some("bash /rivet-seed-entrypoint.bash pg-cdc-primary".to_string()),
        ..svc
    };
    assert!(replication_gap(s, standby, &shared).is_some_and(|w| w.contains("shared seed script")));
}

/// A seed directory mounted whole holds files the image's locale-sorted glob orders only when their names stay in `[0-9a-z_.-]`.
#[test]
fn a_file_inside_a_seed_directory_has_a_sortable_name() {
    let dir = std::env::temp_dir().join(format!("rivet_h1_{}", std::process::id()));
    std::fs::create_dir_all(dir.join("seed")).expect("a temp dir");
    let svc = ComposeService {
        mounts: vec![Mount {
            source: "./seed".to_string(),
            target: "/docker-entrypoint-initdb.d".to_string(),
        }],
        ..entry_and_service("postgres").1
    };
    let anchors = BTreeMap::new();
    let seeds = BTreeSet::from(["seed".to_string()]);
    let read = |_: &str| String::new();
    let site = Site {
        svc: &svc,
        anchors: &anchors,
        engine: SourceType::Postgres,
        seeds: &seeds,
        dir: Path::new(""),
        read_last: &read,
    };
    std::fs::write(dir.join("seed/01-a.sql"), "SELECT 1;").expect("a file");
    assert!(site.unsortable_members(&dir).is_empty());
    std::fs::write(dir.join("seed/02-B.sql"), "SELECT 1;").expect("a file");
    std::fs::write(dir.join("seed/03 c.sql"), "SELECT 1;").expect("a file");
    let mut got = site.unsortable_members(&dir);
    got.sort();
    std::fs::remove_dir_all(&dir).expect("a temp dir to remove");
    assert_eq!(got, vec!["02-B.sql".to_string(), "03 c.sql".to_string()]);
}

/// A seed whose client goes on after an error turns its failure into a healthy marker.
#[test]
fn a_seed_that_goes_on_after_an_error_is_named() {
    let seed = |text: &str| forgiving_seeds(&[("a.sql".to_string(), text.to_string())]);
    assert!(seed("\\set ON_ERROR_STOP on\nSELECT 1;\n").is_empty());
    for text in [
        "\\set ON_ERROR_STOP off\n",
        "\\set on_error_stop 0\n",
        "WHENEVER SQLERROR CONTINUE\n",
        "whenever sqlerror   continue;\n",
        "\\unset ON_ERROR_STOP\n",
        "\\set ON_ERROR_STOP no\n",
        "\\set ON_ERROR_STOP 0\n",
        "\\set ON_ERROR_STOP false\n",
        "-v ON_ERROR_STOP=0\n",
        ":on error ignore\n",
        ":On Error Ignore\n",
    ] {
        assert_eq!(seed(text).len(), 1, "{text:?}");
    }
}

/// Every script the registry exempts from the no-new-shell rule exists and states a dated reason.
#[test]
fn every_exempt_shell_script_exists_and_is_dated() {
    let rows: BTreeMap<String, String> = registry_rows("shell_scripts");
    assert!(!rows.is_empty());
    for (path, reason) in rows {
        assert!(
            Path::new(env!("CARGO_MANIFEST_DIR")).join(&path).is_file(),
            "{path} is exempt but does not exist"
        );
        assert!(
            reason.len() > 11 && reason.starts_with("20"),
            "{path}: the reason carries a date and says what closes it"
        );
    }
}
