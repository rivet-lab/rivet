//! Drift guard for `docs/bench/matrix.yaml`: every `databases[].engine` and `smoke.scenarios[].database` resolves to a `SourceType`, every `harm_metrics` key is one `dev/bench/smoke.py` reads, every key of the seed size blocks is a knob or collection the seed scripts take and every size a non-negative integer (at least 1 for a knob the fixture SQL divides by), and every repository file it points to exists.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use regex::Regex;
use rivet::config::SourceType;
use serde_yaml_ng::{Mapping, Value};

/// The guarded file, repo-relative.
const BENCH_MATRIX: &str = "docs/bench/matrix.yaml";

/// The Mongo seed, repo-relative.
const MONGO_SEED: &str = "seeds/mongo_seed.py";

/// The directory of the fixture seed SQL files, repo-relative.
const FIXTURE_SQL: &str = "seeds/fixture";

/// The harness that reads `harm_metrics`, repo-relative.
const SMOKE: &str = "dev/bench/smoke.py";

/// The `harm_metrics` key that holds the axes every engine shares, not an engine.
const SHARED_HARM_KEY: &str = "universal";

/// The keys of `seed:` that are not a flag of the seed tool: the command, its sizes and the Mongo sizes.
const SEED_KEYS: [&str; 3] = ["tool", "sizes", "mongo"];

/// With every `RIVET_SEED_*` unset, prints each collection of the Mongo seed's `plan()` with 1 when a sentinel in its `RIVET_SEED_<COLLECTION>` comes back from `plan()`, else 0.
const MONGO_PROBE: &str = "import importlib.util as u,os,sys
for k in [k for k in os.environ if k.startswith('RIVET_SEED_')]: del os.environ[k]
s=u.spec_from_file_location('m',sys.argv[1])
m=u.module_from_spec(s)
s.loader.exec_module(m)
names=list(m.plan())
for i,c in enumerate(names): os.environ['RIVET_SEED_'+c.upper()]=str(7340033+i)
got=m.plan()
for i,c in enumerate(names): print(c, int(got.get(c)==7340033+i))";

/// What the keys of a size block name.
#[derive(Clone, Copy)]
enum Keys {
    Knobs,
    EveryCollection,
    SomeCollections,
}

/// One size block of the matrix: its name in messages, its path and what its keys name.
struct SizeBlock {
    at: &'static str,
    path: [&'static str; 2],
    keys: Keys,
}

/// The size blocks of the matrix.
const SIZE_BLOCKS: [SizeBlock; 4] = [
    SizeBlock {
        at: "seed.sizes",
        path: ["seed", "sizes"],
        keys: Keys::Knobs,
    },
    SizeBlock {
        at: "seed.mongo",
        path: ["seed", "mongo"],
        keys: Keys::EveryCollection,
    },
    SizeBlock {
        at: "smoke.seed_sizes",
        path: ["smoke", "seed_sizes"],
        keys: Keys::Knobs,
    },
    SizeBlock {
        at: "smoke.mongo_seed",
        path: ["smoke", "mongo_seed"],
        keys: Keys::SomeCollections,
    },
];

/// The engine the product reads for an engine spelling, through the product's own scheme parser.
fn engine_of(name: &str) -> Option<SourceType> {
    SourceType::from_url_scheme(&format!("{name}://"))
}

/// The `--engine` choices of the harness, as `smoke.py --list-engines` prints them.
fn smoke_engines() -> BTreeSet<String> {
    let out = std::process::Command::new("python3")
        .args([SMOKE, "--list-engines"])
        .current_dir(super::nonvacuity::repo_root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "python3 {SMOKE} --list-engines exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    listed(&String::from_utf8_lossy(&out.stdout))
}

/// The non-blank lines of a listing.
fn listed(text: &str) -> BTreeSet<String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect()
}

/// The `harm_metrics` keys the harness cannot read: neither the shared key nor one of its `--engine` choices.
fn unread_harm_keys(v: &Value, engines: &BTreeSet<String>) -> Vec<String> {
    v.get("harm_metrics")
        .and_then(Value::as_mapping)
        .map(|m| {
            m.keys()
                .filter_map(Value::as_str)
                .filter(|k| *k != SHARED_HARM_KEY && !engines.contains(*k))
                .map(|k| {
                    format!(
                        "harm_metrics key '{k}' is no {SMOKE} --engine ({}): its rows are never read",
                        engines.iter().cloned().collect::<Vec<_>>().join(", ")
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The module a `python3 -m <module> ...` command runs.
fn module_of(command: &str) -> String {
    Regex::new(r"-m\s+([\w.]+)")
        .unwrap()
        .captures(command)
        .map(|c| c[1].to_string())
        .unwrap_or_else(|| panic!("`{command}` runs no `python3 -m <module>`"))
}

/// The long flags a `python3 -m <module> ...` command takes, as its `--help` prints them.
fn tool_flags(command: &str) -> BTreeSet<String> {
    let module = module_of(command);
    let out = std::process::Command::new("python3")
        .args(["-m", &module, "--help"])
        .current_dir(super::nonvacuity::repo_root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "python3 -m {module} --help exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    Regex::new(r"--([a-z][a-z0-9-]*)")
        .unwrap()
        .captures_iter(&String::from_utf8_lossy(&out.stdout))
        .map(|c| c[1].to_string())
        .filter(|f| f != "help")
        .collect()
}

/// The lines one `python3 -c` snippet prints, run from the repository root with one argument.
fn python_lines(code: &str, arg: &str) -> Vec<String> {
    let out = std::process::Command::new("python3")
        .args(["-c", code, arg])
        .current_dir(super::nonvacuity::repo_root())
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "python3 -c ({code}) {arg} exited {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::to_string)
        .collect()
}

/// The size knobs (`KNOBS`) of the `python3 -m <module>` seed tool, in their `--flag` spelling.
fn tool_knobs(command: &str) -> BTreeSet<String> {
    let module = module_of(command);
    python_lines(
        "import importlib,sys\nfor k in importlib.import_module(sys.argv[1]).KNOBS: print(k.replace('_','-'))",
        &module,
    )
    .into_iter()
    .collect()
}

/// The collections `seeds/mongo_seed.py`'s `plan()` returns, and those whose `RIVET_SEED_<COLLECTION>` value `plan()` returns.
fn mongo_seed_surface() -> (BTreeSet<String>, BTreeSet<String>) {
    let mut collections = BTreeSet::new();
    let mut env_knobs = BTreeSet::new();
    for line in python_lines(MONGO_PROBE, MONGO_SEED) {
        let (name, reached) = line.split_once(' ').unwrap_or((line.as_str(), "0"));
        collections.insert(name.to_string());
        if reached == "1" {
            env_knobs.insert(name.to_string());
        }
    }
    (collections, env_knobs)
}

/// The `:name`, `@name` and `$(name)` variables each SQL text names right after `/`, `%`, `DIV` or `MOD` (an opening parenthesis between allowed) or after the first comma of `mod(`, any case, with every `file:line` that does.
fn divisor_sites(files: &[(String, String)]) -> BTreeMap<String, Vec<String>> {
    let operand = Regex::new(
        r"(?i)(?:[/%]|\bdiv\b|\bmod\b|\bmod\s*\([^,()]*,)\s*\(?\s*(?::|@|\$\()([a-z_]+)",
    )
    .unwrap();
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, text) in files {
        for (n, line) in text.lines().enumerate() {
            for c in operand.captures_iter(line) {
                out.entry(c[1].to_lowercase())
                    .or_default()
                    .push(format!("{name}:{}", n + 1));
            }
        }
    }
    out
}

/// Every `seeds/fixture/*.sql` file, as (repo-relative path, text), sorted by path.
fn fixture_sql() -> Vec<(String, String)> {
    let dir = super::nonvacuity::repo_root().join(FIXTURE_SQL);
    let mut files: Vec<(String, String)> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "sql"))
        .map(|p| {
            let name = format!(
                "{FIXTURE_SQL}/{}",
                p.file_name().unwrap_or_default().to_string_lossy()
            );
            (name, std::fs::read_to_string(&p).unwrap())
        })
        .collect();
    files.sort();
    files
}

/// The `--help` flags and `KNOBS` of the seed tool, the knobs the fixture SQL divides by, the collections of the Mongo seed and those whose env knob reaches `plan()`.
struct SeedSurface {
    flags: BTreeSet<String>,
    knobs: BTreeSet<String>,
    divisors: BTreeMap<String, Vec<String>>,
    collections: BTreeSet<String>,
    env_knobs: BTreeSet<String>,
}

/// The seed surface of the seed tool a command names, of the fixture SQL and of the Mongo seed.
fn seed_surface(command: &str) -> SeedSurface {
    let (collections, env_knobs) = mongo_seed_surface();
    SeedSurface {
        flags: tool_flags(command),
        knobs: tool_knobs(command),
        divisors: divisor_sites(&fixture_sql()),
        collections,
        env_knobs,
    }
}

/// The non-empty mapping at `block`'s path of `v`, or what is wrong with it.
fn sizes_at<'a>(v: &'a Value, block: &SizeBlock) -> Result<&'a Mapping, String> {
    let found = block.path.iter().try_fold(v, |at, key| at.get(*key));
    match found.map(|f| (f, f.as_mapping())) {
        Some((_, Some(m))) if !m.is_empty() => Ok(m),
        Some((f, None)) if !f.is_null() => Err(format!(
            "{} is {}, not a mapping of sizes: no size reaches the seed script",
            block.at,
            kind_of(f)
        )),
        _ => Err(format!(
            "{} is missing or empty: no size reaches the seed script",
            block.at
        )),
    }
}

/// The YAML kind of `v`, for a message.
fn kind_of(v: &Value) -> &'static str {
    match v {
        Value::Sequence(_) => "a list",
        Value::Mapping(_) => "a mapping",
        Value::String(_) => "a string",
        Value::Number(_) => "a number",
        Value::Bool(_) => "a boolean",
        Value::Null | Value::Tagged(_) => "empty",
    }
}

/// The keys of `seed:` that are neither in `SEED_KEYS` nor a `--help` flag of the seed tool.
fn seed_key_problems(v: &Value, take: &SeedSurface) -> Vec<String> {
    v.get("seed")
        .and_then(Value::as_mapping)
        .into_iter()
        .flat_map(Mapping::keys)
        .filter_map(Value::as_str)
        .filter(|k| !SEED_KEYS.contains(k) && !take.flags.contains(&k.replace('_', "-")))
        .map(|k| {
            format!(
                "seed key '{k}' is no --{} flag of the seed tool: it never reaches the seed",
                k.replace('_', "-")
            )
        })
        .collect()
}

/// The keys of a size block the seed scripts do not take, and for `Keys::EveryCollection` the collections it leaves without a size.
fn block_key_problems(block: &SizeBlock, sizes: &Mapping, take: &SeedSurface) -> Vec<String> {
    let keys: Vec<&str> = sizes.keys().filter_map(Value::as_str).collect();
    let foreign = |k: &str| match block.keys {
        Keys::Knobs => !take.knobs.contains(&k.replace('_', "-")),
        Keys::EveryCollection | Keys::SomeCollections => {
            !take.collections.contains(k) || !take.env_knobs.contains(k)
        }
    };
    let mut problems: Vec<String> = keys
        .iter()
        .filter(|k| foreign(k))
        .map(|k| match block.keys {
            Keys::Knobs => format!(
                "{} key '{k}' is not in the KNOBS of the seed tool: it is no size the seed takes",
                block.at
            ),
            Keys::EveryCollection | Keys::SomeCollections => format!(
                "{} key '{k}' is no collection of {MONGO_SEED} whose RIVET_SEED_{} reaches plan(): it never reaches the seed",
                block.at,
                k.to_uppercase()
            ),
        })
        .collect();
    let unsized_collections = match block.keys {
        Keys::EveryCollection => take
            .collections
            .iter()
            .filter(|c| !keys.contains(&c.as_str()))
            .collect(),
        Keys::Knobs | Keys::SomeCollections => Vec::new(),
    };
    problems.extend(unsized_collections.into_iter().map(|c| {
        format!(
            "{} declares no size for the collection '{c}' that {MONGO_SEED} writes",
            block.at
        )
    }));
    problems
}

/// The entries of a size block whose value is no non-negative integer, or 0 for a knob the fixture SQL divides by.
fn size_value_problems(block: &SizeBlock, sizes: &Mapping, take: &SeedSurface) -> Vec<String> {
    let mut problems = Vec::new();
    for (k, n) in sizes {
        let key = k.as_str().unwrap_or_default();
        let divides = match block.keys {
            Keys::Knobs => take.divisors.get(key),
            Keys::EveryCollection | Keys::SomeCollections => None,
        };
        match (n.as_u64(), divides) {
            (None, _) => problems.push(format!(
                "{} '{key}' is {}, not a non-negative integer: no seed takes it",
                block.at,
                serde_yaml_ng::to_string(n).unwrap_or_default().trim()
            )),
            (Some(0), Some(sites)) => problems.push(format!(
                "{} '{key}' is 0, but the fixture SQL divides by it ({}): it must be at least 1",
                block.at,
                sites.join(", ")
            )),
            (Some(_), _) => {}
        }
    }
    problems
}

/// What the guard refuses in the `seed:` and `smoke:` size entries: a missing or mistyped size block, a `seed:` key that is no flag nor in `SEED_KEYS`, a size key that is no knob, a Mongo size key that is no collection whose env knob reaches `plan()`, a collection `seed.mongo` leaves without a size, a size that is no non-negative integer or is 0 where the fixture SQL divides by it.
fn seed_problems(v: &Value, take: &SeedSurface) -> Vec<String> {
    let found: Vec<(&SizeBlock, Result<&Mapping, String>)> =
        SIZE_BLOCKS.iter().map(|b| (b, sizes_at(v, b))).collect();
    let missing: Vec<String> = found
        .iter()
        .filter_map(|(_, m)| m.as_ref().err().cloned())
        .collect();
    if !missing.is_empty() {
        return missing;
    }
    let mut problems = seed_key_problems(v, take);
    for (block, sizes) in found
        .iter()
        .filter_map(|(b, m)| m.as_ref().ok().map(|m| (*b, *m)))
    {
        problems.extend(block_key_problems(block, sizes, take));
    }
    for (block, sizes) in found
        .iter()
        .filter_map(|(b, m)| m.as_ref().ok().map(|m| (*b, *m)))
    {
        problems.extend(size_value_problems(block, sizes, take));
    }
    problems
}

/// The string at `key` of `v`, or an empty string.
fn text_at<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

/// The rows of the sequence at `path` under `v`, or none.
fn rows<'a>(v: &'a Value, path: &[&str]) -> Vec<&'a Value> {
    let mut at = Some(v);
    for key in path {
        at = at.and_then(|x| x.get(*key));
    }
    at.and_then(Value::as_sequence)
        .map(|s| s.iter().collect())
        .unwrap_or_default()
}

/// Every engine spelling the matrix names, as (where, spelling).
fn engine_spellings(v: &Value) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (i, db) in rows(v, &["databases"]).into_iter().enumerate() {
        out.push((
            format!("databases[{i}].engine"),
            text_at(db, "engine").to_string(),
        ));
    }
    for (i, sc) in rows(v, &["smoke", "scenarios"]).into_iter().enumerate() {
        out.push((
            format!("smoke.scenarios[{i}].database"),
            text_at(sc, "database").to_string(),
        ));
    }
    out
}

/// Problems with the engines the matrix names: a spelling no `SourceType` reads, a scheme for another engine, a scenario on an undeclared database.
fn engine_problems(v: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    for (at, name) in engine_spellings(v) {
        if engine_of(&name).is_none() {
            problems.push(format!("{at} '{name}' names no SourceType"));
        }
    }
    for (i, db) in rows(v, &["databases"]).into_iter().enumerate() {
        let (name, scheme) = (text_at(db, "engine"), text_at(db, "scheme"));
        let by_scheme = SourceType::from_url_scheme(scheme);
        if by_scheme.is_none() || by_scheme != engine_of(name) {
            problems.push(format!(
                "databases[{i}].scheme '{scheme}' does not read as engine '{name}'"
            ));
        }
    }
    let declared: BTreeSet<&str> = rows(v, &["databases"])
        .into_iter()
        .map(|db| text_at(db, "engine"))
        .collect();
    for (i, sc) in rows(v, &["smoke", "scenarios"]).into_iter().enumerate() {
        let db = text_at(sc, "database");
        if !declared.contains(db) {
            problems.push(format!(
                "smoke.scenarios[{i}].database '{db}' is not a `databases:` engine"
            ));
        }
    }
    problems
}

/// Every repository path the matrix text points to (a `dev/`, `seeds/`, `docs/`, `scripts/`, `tests/` or `src/` path, or a `dev.` module), as repo-relative paths.
fn references(text: &str) -> BTreeSet<String> {
    let path = Regex::new(r"\b(?:dev|seeds|docs|scripts|tests|src)/[\w./-]*").unwrap();
    let module = Regex::new(r"\bdev(?:\.\w+)+").unwrap();
    let mut out: BTreeSet<String> = path
        .find_iter(text)
        .map(|m| m.as_str().trim_end_matches(['.', '/']).to_string())
        .collect();
    out.extend(
        module
            .find_iter(text)
            .map(|m| format!("{}.py", m.as_str().replace('.', "/"))),
    );
    out
}

/// The references of `text` that are not a file or directory under `root`.
fn missing_references(root: &std::path::Path, text: &str) -> Vec<String> {
    references(text)
        .into_iter()
        .filter(|r| !root.join(r).exists())
        .collect()
}

#[test]
fn every_engine_the_bench_matrix_names_is_a_source_type() {
    let text = super::nonvacuity::subject_text(BENCH_MATRIX);
    let v: Value = serde_yaml_ng::from_str(&text).unwrap();
    let names = engine_spellings(&v);
    super::nonvacuity::require_enumerated(
        names.len(),
        6,
        &format!("engine spellings in {BENCH_MATRIX}"),
        "`databases:` or `smoke.scenarios:` moved",
    );
    assert_eq!(engine_problems(&v), Vec::<String>::new(), "{BENCH_MATRIX}");
}

#[test]
fn every_harm_metrics_key_is_an_engine_the_harness_reads() {
    let v: Value = serde_yaml_ng::from_str(&super::nonvacuity::subject_text(BENCH_MATRIX)).unwrap();
    let engines = smoke_engines();
    super::nonvacuity::require_enumerated(
        engines.len(),
        4,
        &format!("--engine choices in {SMOKE}"),
        "`--list-engines` moved",
    );
    assert_eq!(
        unread_harm_keys(&v, &engines),
        Vec::<String>::new(),
        "{BENCH_MATRIX}"
    );
}

#[test]
fn a_harm_key_the_harness_does_not_choose_is_unread() {
    let engines = listed("postgres\nmssql\n\nmongo\n");
    assert_eq!(engines.len(), 3, "{engines:?}");
    assert!(engines.contains("mssql") && !engines.contains("sqlserver"));
    let v: Value = serde_yaml_ng::from_str(
        "harm_metrics:\n  universal: []\n  postgres: []\n  mssql: []\n  sqlserver: []\n  mongodb: []\n",
    )
    .unwrap();
    assert_eq!(
        unread_harm_keys(&v, &engines),
        vec![
            "harm_metrics key 'sqlserver' is no dev/bench/smoke.py --engine (mongo, mssql, postgres): its rows are never read",
            "harm_metrics key 'mongodb' is no dev/bench/smoke.py --engine (mongo, mssql, postgres): its rows are never read",
        ]
    );
}

#[test]
fn every_seed_size_block_passes_the_seed_checks() {
    let v: Value = serde_yaml_ng::from_str(&super::nonvacuity::subject_text(BENCH_MATRIX)).unwrap();
    let tool = v
        .get("seed")
        .map(|s| text_at(s, "tool"))
        .unwrap_or_default();
    assert_eq!(
        seed_problems(&v, &seed_surface(tool)),
        Vec::<String>::new(),
        "{BENCH_MATRIX}"
    );
}

/// The seed surface of `dev.pytools.seed_fixture`, the fixture SQL and the Mongo seed, read once.
fn fixture_surface() -> &'static SeedSurface {
    static SURFACE: OnceLock<SeedSurface> = OnceLock::new();
    SURFACE.get_or_init(|| seed_surface("python3 -m dev.pytools.seed_fixture --yes --"))
}

/// A matrix of a `seed:` block and a `smoke:` block.
fn doc(seed: &str, smoke: &str) -> Value {
    serde_yaml_ng::from_str(&format!("seed:\n  tool: x\n{seed}{smoke}")).unwrap()
}

/// A `seed.mongo` that sizes every collection of the Mongo seed.
const FULL_MONGO: &str = "  mongo: { users: 1, orders: 1, content_items: 1, wide_rows: 1 }\n";

/// A `smoke:` block the guard passes.
const SMOKE_BLOCK: &str =
    "smoke:\n  seed_sizes: { users: 2 }\n  mongo_seed: { content_items: 5 }\n";

#[test]
fn the_seed_surface_is_read_from_the_seed_scripts() {
    let take = fixture_surface();
    assert!(
        take.flags.contains("orders-per-user")
            && take.flags.contains("repeat")
            && !take.flags.contains("help")
            && take.knobs.contains("orders-per-user")
            && !take.knobs.contains("repeat"),
        "{:?} {:?}",
        take.flags,
        take.knobs
    );
    assert_eq!(
        take.collections.iter().collect::<Vec<_>>(),
        ["content_items", "orders", "users", "wide_rows"]
    );
    assert_eq!(take.env_knobs, take.collections);
    assert_eq!(
        take.divisors.keys().collect::<Vec<_>>(),
        ["events_per_user", "orders_per_user", "users"]
    );
    let files = fixture_sql().len();
    for (knob, sites) in &take.divisors {
        assert_eq!(sites.len(), files, "{knob}: {sites:?}");
    }
}

#[test]
fn a_divisor_is_the_right_operand_of_a_division_or_modulus() {
    let sql = |text: &str| divisor_sites(&[("f.sql".to_string(), text.to_string())]);
    for (text, want) in [
        ("1 + (i % :users)", Some("users")),
        ("(i - 1) / :orders_per_user", Some("orders_per_user")),
        ("1 + (i MOD @users)", Some("users")),
        ("(i - 1) DIV @events_per_user", Some("events_per_user")),
        ("CAST(1 + (value % $(users)) AS INT)", Some("users")),
        ("x / (:page_views)", Some("page_views")),
        ("mod(i, :sparse_gap)", Some("sparse_gap")),
        ("1 + (i - 1) * :sparse_gap", None),
        ("generate_series(1, :users * :orders_per_user)", None),
        ("(i % 10)::text", None),
    ] {
        let got = sql(text);
        assert_eq!(
            got.keys().map(String::as_str).collect::<Vec<_>>(),
            want.into_iter().collect::<Vec<_>>(),
            "{text}"
        );
    }
    assert_eq!(sql("a\nb / :users\n")["users"], ["f.sql:2"]);
}

#[test]
fn a_seed_key_or_size_key_the_seed_does_not_take_is_a_problem() {
    let v = doc(
        "  profile: fast\n  tier: release\n  mongo: { users: 1, orders: 1, content_items: 1, wide_rows: 1, events: 5 }\n  sizes:\n    users: 1\n    orders_per_user: 2\n    help: 1\n    repeat: 3\n",
        SMOKE_BLOCK,
    );
    assert_eq!(
        seed_problems(&v, fixture_surface()),
        vec![
            "seed key 'profile' is no --profile flag of the seed tool: it never reaches the seed",
            "seed.sizes key 'help' is not in the KNOBS of the seed tool: it is no size the seed takes",
            "seed.sizes key 'repeat' is not in the KNOBS of the seed tool: it is no size the seed takes",
            "seed.mongo key 'events' is no collection of seeds/mongo_seed.py whose RIVET_SEED_EVENTS reaches plan(): it never reaches the seed",
        ]
    );
    let drift = doc(
        &format!("{FULL_MONGO}  sizes: {{ users: 1 }}\n"),
        "smoke:\n  seed_sizes: { users: 2, help: 3 }\n  mongo_seed: { events: 5 }\n",
    );
    assert_eq!(
        seed_problems(&drift, fixture_surface()),
        vec![
            "smoke.seed_sizes key 'help' is not in the KNOBS of the seed tool: it is no size the seed takes",
            "smoke.mongo_seed key 'events' is no collection of seeds/mongo_seed.py whose RIVET_SEED_EVENTS reaches plan(): it never reaches the seed",
        ]
    );
}

#[test]
fn a_collection_seed_mongo_leaves_without_a_size_is_a_problem() {
    let dropped = doc(
        "  mongo: { users: 1 }\n  sizes: { users: 1 }\n",
        SMOKE_BLOCK,
    );
    assert_eq!(
        seed_problems(&dropped, fixture_surface()),
        vec![
            "seed.mongo declares no size for the collection 'content_items' that seeds/mongo_seed.py writes",
            "seed.mongo declares no size for the collection 'orders' that seeds/mongo_seed.py writes",
            "seed.mongo declares no size for the collection 'wide_rows' that seeds/mongo_seed.py writes",
        ]
    );
    let sound = doc(
        &format!("{FULL_MONGO}  sizes: {{ users: 1 }}\n"),
        SMOKE_BLOCK,
    );
    assert_eq!(
        seed_problems(&sound, fixture_surface()),
        Vec::<String>::new()
    );
}

#[test]
fn a_missing_or_mistyped_size_block_is_a_problem() {
    let bare = doc("  sizes: {}\n", SMOKE_BLOCK);
    assert_eq!(
        seed_problems(&bare, fixture_surface()),
        vec![
            "seed.sizes is missing or empty: no size reaches the seed script",
            "seed.mongo is missing or empty: no size reaches the seed script",
        ]
    );
    let listed_mongo = doc("  mongo: [users]\n  sizes: { users: 1 }\n", SMOKE_BLOCK);
    assert_eq!(
        seed_problems(&listed_mongo, fixture_surface()),
        vec!["seed.mongo is a list, not a mapping of sizes: no size reaches the seed script"]
    );
}

#[test]
fn zero_passes_only_where_no_fixture_sql_divides_by_the_knob() {
    let zero = doc(
        &format!(
            "{FULL_MONGO}  sizes: {{ users: 1, page_views: 0, content_items: 0, coalesce_rows: 0, sparse_rows: 0, sparse_gap: 0 }}\n"
        ),
        "smoke:\n  seed_sizes: { users: 1 }\n  mongo_seed: { users: 0, orders: 0, content_items: 0, wide_rows: 0 }\n",
    );
    assert_eq!(
        seed_problems(&zero, fixture_surface()),
        Vec::<String>::new()
    );
    let divisors = doc(
        &format!("{FULL_MONGO}  sizes: {{ users: 0, orders_per_user: 0, events_per_user: 0 }}\n"),
        "smoke:\n  seed_sizes: { users: 0 }\n  mongo_seed: { content_items: 5 }\n",
    );
    assert_eq!(
        seed_problems(&divisors, fixture_surface()),
        vec![
            "seed.sizes 'users' is 0, but the fixture SQL divides by it (seeds/fixture/mssql.sql:178, seeds/fixture/mysql.sql:184, seeds/fixture/postgres.sql:157): it must be at least 1",
            "seed.sizes 'orders_per_user' is 0, but the fixture SQL divides by it (seeds/fixture/mssql.sql:125, seeds/fixture/mysql.sql:149, seeds/fixture/postgres.sql:124): it must be at least 1",
            "seed.sizes 'events_per_user' is 0, but the fixture SQL divides by it (seeds/fixture/mssql.sql:151, seeds/fixture/mysql.sql:164, seeds/fixture/postgres.sql:138): it must be at least 1",
            "smoke.seed_sizes 'users' is 0, but the fixture SQL divides by it (seeds/fixture/mssql.sql:178, seeds/fixture/mysql.sql:184, seeds/fixture/postgres.sql:157): it must be at least 1",
        ]
    );
}

#[test]
fn a_size_that_is_no_non_negative_integer_is_a_problem() {
    for (seed, smoke, want) in [
        (
            "  sizes: { users: -1 }\n",
            SMOKE_BLOCK,
            "seed.sizes 'users' is -1, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: abc }\n",
            SMOKE_BLOCK,
            "seed.sizes 'users' is abc, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: 1, sparse_rows: -1 }\n",
            SMOKE_BLOCK,
            "seed.sizes 'sparse_rows' is -1, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: 5.5 }\n",
            SMOKE_BLOCK,
            "seed.sizes 'users' is 5.5, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: 1 }\n",
            "smoke:\n  seed_sizes: { users: -2 }\n  mongo_seed: { content_items: 5 }\n",
            "smoke.seed_sizes 'users' is -2, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: 1 }\n",
            "smoke:\n  seed_sizes: { users: 2 }\n  mongo_seed: { content_items: abc }\n",
            "smoke.mongo_seed 'content_items' is abc, not a non-negative integer: no seed takes it",
        ),
        (
            "  sizes: { users: 1 }\n",
            "smoke:\n  seed_sizes: { users: 2 }\n  mongo_seed: { content_items: 5.5 }\n",
            "smoke.mongo_seed 'content_items' is 5.5, not a non-negative integer: no seed takes it",
        ),
    ] {
        let v = doc(&format!("{FULL_MONGO}{seed}"), smoke);
        assert_eq!(
            seed_problems(&v, fixture_surface()),
            vec![want],
            "{seed}{smoke}"
        );
    }
}

#[test]
fn every_file_the_bench_matrix_points_to_exists() {
    let text = super::nonvacuity::subject_text(BENCH_MATRIX);
    let root = super::nonvacuity::repo_root();
    super::nonvacuity::require_enumerated(
        references(&text).len(),
        3,
        &format!("file references in {BENCH_MATRIX}"),
        "the seed tool or the harness reference moved",
    );
    assert_eq!(
        missing_references(&root, &text),
        Vec::<String>::new(),
        "{BENCH_MATRIX} points to files that are gone"
    );
}

#[test]
fn a_misspelled_engine_or_a_scheme_for_another_engine_is_a_problem() {
    let v: Value = serde_yaml_ng::from_str(
        "databases:\n  - { engine: postgress, scheme: \"postgresql://\" }\n  - { engine: mysql, scheme: \"sqlserver://\" }\n\
         harm_metrics:\n  universal: []\n  mongodb: []\n\
         smoke:\n  scenarios:\n    - { database: mongodb }\n",
    )
    .unwrap();
    assert_eq!(
        engine_problems(&v),
        vec![
            "databases[0].engine 'postgress' names no SourceType",
            "databases[0].scheme 'postgresql://' does not read as engine 'postgress'",
            "databases[1].scheme 'sqlserver://' does not read as engine 'mysql'",
            "smoke.scenarios[0].database 'mongodb' is not a `databases:` engine",
        ]
    );
}

#[test]
fn a_path_and_a_dotted_module_are_references_and_a_gone_one_is_missing() {
    let text = "seed: python3 -m dev.pytools.seed_fixture\n# see seeds/fixture/<engine>.sql and dev/bench/gone.py.\n";
    assert_eq!(
        references(text).into_iter().collect::<Vec<_>>(),
        vec![
            "dev/bench/gone.py",
            "dev/pytools/seed_fixture.py",
            "seeds/fixture"
        ]
    );
    assert_eq!(
        missing_references(&super::nonvacuity::repo_root(), text),
        vec!["dev/bench/gone.py"]
    );
}
