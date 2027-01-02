//! ONE skip policy for the live suite across its CI runners.
//!
//! A live test's `#[ignore = "..."]` reason says who runs it: a `gate-only` flag in the
//! prefix (`live+gate-only: ...`) means no CI job holds its topology and the release gate is
//! its only runner; every other live_suite test is in `live-full`'s filter (or in
//! `mongo-versions` for a test whose path names mongo) and, minus the named E2E-only cuts,
//! runs in the `e2e` job on Sundays. `live-full` runs its whole filter on Sundays; on the other
//! nights only what the hosted gate half does not run, which `nightly_structure.py narrow` derives. The CI filters are substring lists kept by hand in nightly-live.yml;
//! these tests grade them against the markers, in both directions: a gate-only test that a
//! CI filter still selects (the `*_failover_to_the_standby` red run), and a filter term that
//! drops a test CI could run (`--skip mongo` took 14 live_suite tests from every CI job,
//! `--skip validates` took two Postgres audit tests by a name collision). The topology a test needs
//! is read from the code, not the label: `SqlEngine::second_service` in tests/common/sql_engine.rs
//! names the compose service behind a second database, and a test that reaches it is graded
//! against the services each CI stack starts.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::live_call_graph::{Tree, fn_name, ident, mentioned_names};

const NIGHTLY: &str = ".github/workflows/nightly-live.yml";

/// Tests the E2E job skips although the nightly runs them, each with its reason.
const E2E_ONLY_SKIPS: &[(&str, &str)] = &[
    (
        "content_export",
        "the 50K-row content_items fixture takes minutes to seed; the hosted gate half runs it nightly, live-full on Sundays",
    ),
    (
        "property_no_debris_after_stop",
        "the matrix outlasts the pr profile's 1200 s kill on a hosted leg; the hosted gate half grades it nightly, live-full on Sundays",
    ),
];

struct IgnoredTest {
    path: String,
    reason: String,
}

impl IgnoredTest {
    /// True when the reason's prefix carries the `gate-only` flag (`live+gate-only: ...`).
    fn gate_only(&self) -> bool {
        let prefix = self.reason.split_once(':').map_or("", |(p, _)| p);
        prefix.split('+').any(|f| f == "gate-only")
    }
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Every `#[ignore]`d test fn of one file as `<module>::<fn>` (or a bare `<fn>` without a module).
fn ignored_in(file: &Path, module: Option<&str>) -> Vec<IgnoredTest> {
    let src =
        std::fs::read_to_string(file).unwrap_or_else(|e| panic!("read {}: {e}", file.display()));
    let mut out = Vec::new();
    let mut reason: Option<String> = None;
    for line in src.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("#[ignore = \"") {
            reason = Some(rest.split('"').next().unwrap_or_default().to_string());
        } else if t == "#[ignore]" {
            reason = Some(String::new());
        } else if let Some(r) = reason.take() {
            if let Some(name) = fn_name(t) {
                let path = module.map_or(name.clone(), |m| format!("{m}::{name}"));
                out.push(IgnoredTest { path, reason: r });
            } else {
                reason = Some(r); // another attribute or a doc line sits between
            }
        }
    }
    out
}

/// `*.rs` files directly under `tests/<subdir>`, sorted.
fn rs_files(subdir: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(root().join("tests").join(subdir))
        .unwrap_or_else(|e| panic!("read tests/{subdir}: {e}"))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .collect();
    files.sort();
    files
}

/// Every ignored test of the live suite and of the product crates, keyed `<module>::<fn>` (the module is the file stem).
fn live_tests() -> Vec<IgnoredTest> {
    rs_files("live")
        .iter()
        .chain(&crate_files())
        .flat_map(|f| ignored_in(f, Some(f.file_stem().unwrap().to_str().unwrap())))
        .collect()
}

/// The `.rs` files of the product: the nightly archive builds the unit tests of every default member.
fn crate_files() -> Vec<PathBuf> {
    let mut files = Vec::new();
    for dir in ["src", "crates"] {
        crate::skip_is_not_a_pass_guard::rs_files(&root().join(dir), &mut files);
    }
    files.sort();
    files
}

/// Ignored tests of every OTHER test binary, so a filter term aimed at them is not read as stale.
fn other_ignored_paths() -> Vec<String> {
    let mut out: Vec<String> = rs_files("type_roundtrip")
        .iter()
        .flat_map(|f| ignored_in(f, Some(f.file_stem().unwrap().to_str().unwrap())))
        .map(|t| t.path)
        .collect();
    out.extend(
        rs_files("")
            .iter()
            .flat_map(|f| ignored_in(f, None))
            .map(|t| t.path),
    );
    out
}

/// The `run:` text of one step of one job in a workflow file.
fn step_run(workflow: &str, job: &str, step: &str) -> String {
    let text = std::fs::read_to_string(root().join(workflow))
        .unwrap_or_else(|e| panic!("read {workflow}: {e}"));
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("parse {workflow}: {e}"));
    let steps = doc["jobs"][job]["steps"]
        .as_sequence()
        .unwrap_or_else(|| panic!("{workflow}: no job `{job}` with steps"));
    steps
        .iter()
        .find(|s| s["name"].as_str() == Some(step))
        .unwrap_or_else(|| panic!("{workflow}: job `{job}` lost its `{step}` step"))["run"]
        .as_str()
        .unwrap_or_else(|| panic!("{workflow}: `{step}` has no run:"))
        .to_string()
}

/// True when any `docker compose ... up -d` line of the job's run texts names a service `is_service` accepts.
fn job_starts(workflow: &str, job: &str, is_service: impl Fn(&str) -> bool) -> bool {
    let text = std::fs::read_to_string(root().join(workflow)).unwrap();
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&text).unwrap();
    doc["jobs"][job]["steps"]
        .as_sequence()
        .unwrap_or_else(|| panic!("{workflow}: no job `{job}`"))
        .iter()
        .filter_map(|s| s["run"].as_str())
        .flat_map(|r| r.lines())
        .filter(|l| l.contains("docker compose") && l.contains("up -d"))
        .any(|l| l.split_whitespace().any(&is_service))
}

/// The substrings after every `--skip` in a libtest command.
fn libtest_skips(run: &str) -> Vec<String> {
    let words: Vec<&str> = run.split_whitespace().collect();
    words
        .windows(2)
        .filter(|w| w[0] == "--skip")
        .map(|w| w[1].to_string())
        .collect()
}

/// The `test(X)` substrings of a nextest `-E` expression, split at its `not`: (selected, excluded).
fn nextest_terms(run: &str) -> (Vec<String>, Vec<String>) {
    let expr = run
        .split_once("-E '")
        .and_then(|(_, rest)| rest.split_once('\''))
        .map(|(e, _)| e)
        .unwrap_or_else(|| panic!("no -E '...' filter in: {run}"));
    let not_at = expr.find("not ").unwrap_or(expr.len());
    let (mut inc, mut exc) = (Vec::new(), Vec::new());
    for (i, _) in expr.match_indices("test(") {
        let term = expr[i + "test(".len()..]
            .split(')')
            .next()
            .unwrap()
            .to_string();
        if i < not_at {
            inc.push(term)
        } else {
            exc.push(term)
        }
    }
    (inc, exc)
}

fn hit(path: &str, terms: &[String]) -> bool {
    terms.iter().any(|t| path.contains(t.as_str()))
}

/// The three CI runners' selection rules, read from the nightly workflow.
struct Runners {
    e2e_skips: Vec<String>,
    nightly_excludes: Vec<String>,
    mongo_includes: Vec<String>,
    mongo_excludes: Vec<String>,
}

impl Runners {
    fn load() -> Self {
        let e2e_skips = libtest_skips(&step_run(
            NIGHTLY,
            "e2e",
            "Run live cargo integration tests",
        ));
        let (nightly_inc, nightly_excludes) =
            nextest_terms(&step_run(NIGHTLY, "live-full", "Run FULL live suite"));
        assert!(
            nightly_inc.is_empty(),
            "live-full selects by exclusion only; got includes {nightly_inc:?}"
        );
        let (mongo_includes, mongo_excludes) =
            nextest_terms(&step_run(NIGHTLY, "mongo-versions", "Run Mongo live tests"));
        assert!(
            e2e_skips.len() >= 10 && nightly_excludes.len() >= 10 && !mongo_includes.is_empty(),
            "the filter parsers read too little: e2e {e2e_skips:?}, nightly {nightly_excludes:?}, mongo {mongo_includes:?}"
        );
        Self {
            e2e_skips,
            nightly_excludes,
            mongo_includes,
            mongo_excludes,
        }
    }
    fn e2e(&self, t: &IgnoredTest) -> bool {
        !hit(&t.path, &self.e2e_skips)
    }
    fn nightly(&self, t: &IgnoredTest) -> bool {
        !hit(&t.path, &self.nightly_excludes)
    }
    fn mongo(&self, t: &IgnoredTest) -> bool {
        hit(&t.path, &self.mongo_includes) && !hit(&t.path, &self.mongo_excludes)
    }
}

fn live_tests_checked() -> Vec<IgnoredTest> {
    let tests = live_tests();
    let gate_only = tests.iter().filter(|t| t.gate_only()).count();
    assert!(
        tests.len() > 1000 && gate_only >= 10,
        "the live-test parser read too little: {} tests, {gate_only} gate-only",
        tests.len()
    );
    tests
}

/// A `gate-only` test is one no CI job can run: every CI filter must exclude it, or CI goes red on topology.
#[test]
fn a_gate_only_live_test_is_skipped_by_every_ci_runner() {
    let r = Runners::load();
    let leaks: Vec<String> = live_tests_checked()
        .iter()
        .filter(|t| t.gate_only())
        .filter_map(|t| {
            let by: Vec<&str> = [
                (r.e2e(t), "nightly e2e"),
                (r.nightly(t), "nightly live-full"),
                (r.mongo(t), "nightly mongo-versions"),
            ]
            .into_iter()
            .filter(|(sel, _)| *sel)
            .map(|(_, who)| who)
            .collect();
            (!by.is_empty()).then(|| {
                format!(
                    "{} (reason: {}) is selected by {}",
                    t.path,
                    t.reason,
                    by.join(", ")
                )
            })
        })
        .collect();
    assert!(
        leaks.is_empty(),
        "live tests marked `live+gate-only` that a CI runner still selects — add `--skip <fn>` to the E2E \
         step and `test(<fn>)` to the nightly's exclusion (or `and not` in mongo-versions):\n{}",
        leaks.join("\n")
    );
}

/// Everything CI can hold, the nightly runs: a skipped test without the marker is a silent coverage loss.
#[test]
fn every_other_live_test_runs_in_the_nightly_or_the_mongo_job() {
    let r = Runners::load();
    let dropped: Vec<String> = live_tests_checked()
        .iter()
        .filter(|t| !t.gate_only() && !r.nightly(t) && !r.mongo(t))
        .map(|t| format!("{} (reason: {})", t.path, t.reason))
        .collect();
    assert!(
        dropped.is_empty(),
        "live tests no CI job runs and no marker excuses: either a filter term catches them by a name \
         collision (rename the test or tighten the term), or they need a topology CI cannot hold — then \
         mark them `#[ignore = \"live+gate-only: ...\"]`:\n{}",
        dropped.join("\n")
    );
}

/// The E2E job is the nightly minus the named time cuts; it never drops anything else, and never adds.
#[test]
fn e2e_runs_what_the_nightly_runs_minus_the_named_cuts() {
    let r = Runners::load();
    let cuts: Vec<String> = E2E_ONLY_SKIPS.iter().map(|(s, _)| s.to_string()).collect();
    let drift: Vec<String> = live_tests_checked()
        .iter()
        .filter(|t| !t.gate_only() && r.e2e(t) != r.nightly(t))
        .filter(|t| !(r.nightly(t) && hit(&t.path, &cuts)))
        .map(|t| format!("{}: e2e={} nightly={}", t.path, r.e2e(t), r.nightly(t)))
        .collect();
    assert!(
        drift.is_empty(),
        "the E2E and nightly live filters disagree outside E2E_ONLY_SKIPS {cuts:?}; both lists must \
         name the same tests:\n{}",
        drift.join("\n")
    );
    assert!(
        live_tests_checked().iter().any(|t| hit(&t.path, &cuts)),
        "E2E_ONLY_SKIPS names no live test — a stale cut"
    );
    let still_run: Vec<String> = live_tests_checked()
        .iter()
        .filter(|t| !t.gate_only() && hit(&t.path, &cuts) && r.e2e(t))
        .map(|t| t.path.clone())
        .collect();
    assert!(
        still_run.is_empty(),
        "E2E_ONLY_SKIPS names tests the E2E job still runs; its `--skip` list must carry every cut:\n{}",
        still_run.join("\n")
    );
}

/// A stack that starts no mongo service must skip every mongo test; the mongo job must run them.
#[test]
fn a_stack_without_mongo_skips_every_mongo_test() {
    let r = Runners::load();
    let tests = live_tests_checked();
    for (workflow, job, sel) in [
        (NIGHTLY, "e2e", &r.e2e_skips),
        (NIGHTLY, "live-full", &r.nightly_excludes),
    ] {
        if job_starts(workflow, job, |w| w.starts_with("mongo")) {
            continue;
        }
        let leaks: Vec<&str> = tests
            .iter()
            .filter(|t| t.path.contains("mongo") && !hit(&t.path, sel))
            .map(|t| t.path.as_str())
            .collect();
        assert!(
            leaks.is_empty(),
            "{workflow} `{job}` starts no mongo service yet selects mongo tests: {leaks:?}"
        );
    }
    let orphans: Vec<String> = tests
        .iter()
        .filter(|t| t.path.contains("mongo") && !t.gate_only() && !r.mongo(t))
        .map(|t| t.path.clone())
        .collect();
    assert!(
        orphans.is_empty(),
        "mongo tests the mongo-versions job does not select (and no marker excuses): {orphans:?}"
    );
}

/// A filter term that matches no ignored test in any binary is a stale line that reads as a decision; the `open_defect_` CLASS term stays, empty, while no product defect is open.
#[test]
fn every_ci_skip_term_still_names_a_test() {
    let r = Runners::load();
    let mut paths: Vec<String> = live_tests_checked().into_iter().map(|t| t.path).collect();
    paths.extend(other_ignored_paths());
    let all: Vec<&String> = [
        &r.e2e_skips,
        &r.nightly_excludes,
        &r.mongo_includes,
        &r.mongo_excludes,
    ]
    .into_iter()
    .flatten()
    .collect();
    let stale: Vec<&String> = all
        .into_iter()
        .filter(|term| term.as_str() != "open_defect_")
        .filter(|term| !paths.iter().any(|p| p.contains(term.as_str())))
        .collect();
    assert!(
        stale.is_empty(),
        "CI filter terms that match no ignored test under tests/: {stale:?}"
    );
}

/// An `open_defect_*` cell fails until its fix lands, so only the gate's known-red ledger may run it; any other name must not borrow the term.
#[test]
fn an_open_defect_cell_is_gate_only_and_named_in_the_known_red_ledger() {
    let ledger = std::fs::read_to_string(root().join("dev/release_oracle/known_red.py")).unwrap();
    let tests = live_tests_checked();
    let wrong: Vec<String> = tests
        .iter()
        .filter(|t| {
            let open = t
                .path
                .split("::")
                .last()
                .unwrap()
                .starts_with("open_defect_");
            open != t.path.contains("open_defect_") || (open && !t.gate_only())
        })
        .map(|t| format!("{} (reason: {})", t.path, t.reason))
        .collect();
    assert!(
        wrong.is_empty(),
        "an `open_defect_*` live test must be marked `live+gate-only`, and no other test may carry the term:\n{}",
        wrong.join("\n")
    );
    let unlisted: Vec<&str> = tests
        .iter()
        .filter(|t| t.path.contains("open_defect_") && !ledger.contains(&format!("\"{}\"", t.path)))
        .map(|t| t.path.as_str())
        .collect();
    assert!(
        unlisted.is_empty(),
        "`open_defect_*` cells with no entry in dev/release_oracle/known_red.py (a fixed defect drops the prefix and the marker with its entry): {unlisted:?}"
    );
}

/// A second database an engine's `second_service` names: the source engine that drives it, its `SqlEngine` variant, the compose service and the URL accessor.
struct SecondDatabase {
    source: String,
    sql: String,
    service: String,
    accessor: String,
}

/// The `Some((service, accessor))` arms of `SqlEngine::second_service`, each paired with the `SourceType` whose `LiveSource::of` arm names that `SqlEngine` variant.
fn second_database_services(src: &str) -> Vec<SecondDatabase> {
    let arms = src
        .split_once("fn second_service(self)")
        .and_then(|(_, rest)| rest.split_once("match self {"))
        .and_then(|(_, rest)| rest.split_once("\n        }\n"))
        .map(|(arms, _)| arms)
        .unwrap_or_else(|| panic!("tests/common/sql_engine.rs lost `SqlEngine::second_service`"));
    let rows: Vec<&str> = arms.split("SqlEngine::").skip(1).collect();
    assert!(
        !rows.is_empty() && arms.matches("=>").count() == rows.len(),
        "`second_service` arms are each `SqlEngine::X => None` or `SqlEngine::X => Some((\"service\", accessor))`, with no wildcard arm: {arms:?}"
    );
    rows.into_iter()
        .filter_map(|row| {
            let sql = ident(row);
            let rhs = row.split_once("=>").map(|(_, rhs)| rhs.trim_start())?;
            if rhs.starts_with("None") {
                return None;
            }
            let literal = rhs.strip_prefix("Some((\"").and_then(|r| r.split_once('"'));
            let accessor = literal
                .and_then(|(_, rest)| rest.strip_prefix(','))
                .and_then(|rest| rest.split(')').next())
                .and_then(|path| path.rsplit("::").next())
                .map(str::trim)
                .unwrap_or_default();
            let (Some((service, _)), false) = (literal, accessor.is_empty()) else {
                panic!("`second_service` arm of {sql} is `None` or `Some((\"service\", accessor))` with the service spelled as a literal, so the guard reads which compose service it needs: {row:?}");
            };
            let arm = format!("=> LiveSource::Sql(SqlEngine::{sql})");
            let source = src
                .split_once(&arm)
                .and_then(|(head, _)| head.rsplit_once("SourceType::"))
                .map(|(_, rest)| ident(rest))
                .unwrap_or_else(|| {
                    panic!("`LiveSource::of` has no `SourceType::.. {arm}` arm for the {sql} second database")
                });
            Some(SecondDatabase {
                source,
                sql,
                service: service.to_string(),
                accessor: accessor.to_string(),
            })
        })
        .collect()
}

/// Every name written after `SourceType::` or `SqlEngine::` in `text`.
fn engine_paths(text: &str) -> Vec<String> {
    ["SourceType::", "SqlEngine::"]
        .iter()
        .flat_map(|ty| text.match_indices(ty))
        .map(|(at, ty)| ident(&text[at + ty.len()..]))
        .collect()
}

/// The engine variants `LiveSource::of` matches, as `SourceType::X` and `SqlEngine::Y` names.
fn engine_variants(src: &str) -> HashSet<String> {
    let arms = src
        .split_once("pub fn of(kind: SourceType)")
        .and_then(|(_, rest)| rest.split_once("\n    }\n"))
        .map(|(arms, _)| arms)
        .unwrap_or_else(|| panic!("tests/common/sql_engine.rs lost `LiveSource::of`"));
    engine_paths(arms).into_iter().collect()
}

/// The seam the closure does not enter: a test reaching it has reached the leaf, and its own text names every accessor.
const SEAM_FNS: &[&str] = &["second_database", "second_service"];

/// The words a test that needs a second compose service reaches: `second_database` or the URL accessor of a row of `table`.
fn second_words(table: &[SecondDatabase]) -> HashSet<&str> {
    std::iter::once("second_database")
        .chain(table.iter().map(|row| row.accessor.as_str()))
        .collect()
}

/// The compose services a test of `module` named `test` needs beyond the base stack: a test whose reached fns, in any file, mention `second_database` needs the service of every engine any reached fn names as a `SqlEngine` or `SourceType` variant, and all of them when the test names none or any reached fn names the engine type by anything but a variant (a loop over `SourceType::ALL`).
fn services_needed(
    tree: &Tree,
    module: &str,
    test: &str,
    table: &[SecondDatabase],
    variants: &HashSet<String>,
    toward: &HashSet<usize>,
) -> Vec<String> {
    let Some(body) = tree.body(module, test) else {
        return Vec::new();
    };
    if mentioned_names(body).is_disjoint(&second_words(table))
        && !tree.names_one_of(module, test, toward)
    {
        return Vec::new();
    }
    let Some((own, names)) = tree.reached(module, test, SEAM_FNS) else {
        return Vec::new();
    };
    let seam: HashSet<&str> = SEAM_FNS.iter().copied().collect();
    let reached: Vec<&str> = std::iter::once(own)
        .chain(tree.texts_toward(&names, &seam))
        .collect();
    let named: Vec<&str> = reached
        .iter()
        .copied()
        .chain(tree.texts_in(&names, module))
        .collect();
    let all_text: Vec<&str> = std::iter::once(own)
        .chain(tree.texts_of_live(&names))
        .chain(reached.iter().copied())
        .collect();
    let words: HashSet<&str> = tree
        .words_of(&names)
        .into_iter()
        .chain(mentioned_names(body))
        .collect();
    let reaches = |name: &str| words.contains(name);
    let paths = engine_paths(body);
    let every_engine = paths.is_empty()
        || all_text
            .iter()
            .flat_map(|b| engine_paths(b))
            .any(|p| !variants.contains(&p));
    table
        .iter()
        .filter(|row| {
            let names_engine = named.iter().any(|b| {
                b.contains(&format!("SqlEngine::{}", row.sql))
                    || b.contains(&format!("SourceType::{}", row.source))
            });
            ((names_engine || every_engine) && reaches("second_database")) || reaches(&row.accessor)
        })
        .map(|row| row.service.clone())
        .collect()
}

/// A test that reaches a second compose service (`second_database`, or its URL accessor) runs only on a CI stack that starts the service.
#[test]
fn a_live_test_needing_a_second_service_runs_only_on_a_stack_that_starts_it() {
    let r = Runners::load();
    let table = second_database_services(
        &std::fs::read_to_string(root().join("tests/common/sql_engine.rs")).unwrap(),
    );
    let variants = engine_variants(
        &std::fs::read_to_string(root().join("tests/common/sql_engine.rs")).unwrap(),
    );
    let tree = Tree::read(&root());
    let toward = tree.leading_to(&second_words(&table), SEAM_FNS);
    let mut found = 0;
    let mut bad = Vec::new();
    for t in live_tests_checked() {
        let (module, name) = t.path.split_once("::").unwrap();
        for service in services_needed(&tree, module, name, &table, &variants, &toward) {
            found += 1;
            for (job, selected) in [
                ("e2e", r.e2e(&t)),
                ("live-full", r.nightly(&t)),
                ("mongo-versions", r.mongo(&t)),
            ] {
                if selected && !job_starts(NIGHTLY, job, |w| w == service) {
                    bad.push(format!(
                        "{} (reason: {}) needs the `{service}` service, the nightly `{job}` stack does not start it",
                        t.path, t.reason
                    ));
                }
            }
        }
    }
    assert!(
        found >= 1,
        "no live test reaches a second compose service; the seam scan reads too little"
    );
    assert!(
        bad.is_empty(),
        "a live test whose topology the CI stacks lack must be marked `live+gate-only` and named in every CI filter:\n{}",
        bad.join("\n")
    );
}

/// No macro or closure-holding static of the live suite wraps a second-database call, for the closure follows fns by name and has no node for them.
#[test]
fn no_macro_or_fn_pointer_static_wraps_a_second_database_call() {
    let table = second_database_services(
        &std::fs::read_to_string(root().join("tests/common/sql_engine.rs")).unwrap(),
    );
    let mut seam: HashSet<&str> = table.iter().map(|r| r.accessor.as_str()).collect();
    seam.extend(SEAM_FNS);
    let tree = Tree::read(&root());
    let hidden = tree.opaque_mentioning(&seam);
    assert_eq!(
        hidden,
        Vec::<&str>::new(),
        "a `macro_rules!` or a fn-pointer static that reaches `second_database` or its URL accessor hides the compose service from this guard; write a fn"
    );
}

/// The parsers against planted text, so a passing policy is a graded one.
#[test]
fn the_filter_parsers_read_what_the_workflows_write() {
    assert_eq!(
        libtest_skips("cargo test -- --ignored --skip a --skip b_c\n  --skip d"),
        ["a", "b_c", "d"]
    );
    let (inc, exc) = nextest_terms("x -E 'not (test(a) or test(b)\n or test(c))'");
    assert!(inc.is_empty() && exc == ["a", "b", "c"], "{inc:?} {exc:?}");
    let (inc, exc) = nextest_terms("-E 'binary(live_suite) and test(mongo) and not (test(z))'");
    assert!(inc == ["mongo"] && exc == ["z"], "{inc:?} {exc:?}");
    let dir = std::env::temp_dir().join(format!("skip_policy_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let f = dir.join("m.rs");
    std::fs::write(&f, "#[test]\n#[ignore = \"live+gate-only: x\"]\n#[should_panic]\nfn a() {}\n/// fn not_me()\n#[test]\n#[ignore]\npub fn b() {}\n#[test]\nfn c() {}\n").unwrap();
    let got = ignored_in(&f, Some("m"));
    let _ = std::fs::remove_dir_all(&dir);
    let seen: Vec<(&str, bool)> = got
        .iter()
        .map(|t| (t.path.as_str(), t.gate_only()))
        .collect();
    assert_eq!(seen, [("m::a", true), ("m::b", false)]);
    let table = second_database_services(
        "SourceType::Postgres => LiveSource::Sql(SqlEngine::Pg),\n\
         #[cfg(feature = \"oracle\")]\nSourceType::Oracle => LiveSource::Sql(SqlEngine::Ora),\n\
         fn second_service(self) -> Option<(&'static str, fn() -> String)> {\n        match self {\n\
         \x20           SqlEngine::Pg => None,\n\
         \x20           SqlEngine::Ora => Some((\"svc-two\", super::two_url)),\n        }\n    }\n",
    );
    assert_eq!(
        table
            .iter()
            .map(|r| (&*r.source, &*r.sql, &*r.service, &*r.accessor))
            .collect::<Vec<_>>(),
        [("Oracle", "Ora", "svc-two", "two_url")],
        "a row pairs its source engine with the SqlEngine variant its LiveSource::of arm names, not by spelling"
    );
    let variants = engine_variants(
        "pub fn of(kind: SourceType) -> LiveSource {\n        match kind {\n\
         \x20           SourceType::Postgres => LiveSource::Sql(SqlEngine::Pg),\n\
         \x20           SourceType::Oracle => LiveSource::Sql(SqlEngine::Ora),\n        }\n    }\n",
    );
    assert_eq!(variants.len(), 4, "{variants:?}");
    let template = "fn generic(engine: SqlEngine) {\n    let other = engine.second_database(\"t\");\n}\n\
        #[test]\nfn generic_pg() {\n    generic(SqlEngine::Pg);\n}\n\
        #[test]\nfn generic_oracle() {\n    generic(SqlEngine::Ora);\n}\n\
        #[test]\nfn generated_second() {\n    generic(sql(SourceType::Oracle));\n}\n\
        #[test]\nfn generated_plain() {\n    generic(sql(SourceType::Postgres));\n}\n\
        #[test]\nfn bound() {\n    generic(kind);\n}\n\
        #[test]\nfn passed_bare() {\n    wrapped(SourceType::Oracle);\n}\n\
        #[test]\nfn direct() {\n    let u = two_url();\n}\n\
        #[test]\nfn generic_oracle_twin() {\n    not_generic(SqlEngine::Ora);\n}\n\
        #[test]\nfn engine_loop() {\n    for kind in SourceType::ALL {\n        generic(sql(kind));\n    }\n}\n\
        #[test]\nfn engine_loop_named() {\n    for kind in SqlEngine::ALL {\n        generic(kind);\n    }\n}\n\
        #[test]\nfn through_crate_fn() {\n    reach_second();\n}\n\
        #[test]\nfn through_super_fn() {\n    super_second();\n}\n\
        #[test]\nfn through_async_fn() {\n    async_second();\n}\n\
        #[test]\nfn through_extern_fn() {\n    extern_second();\n}\n\
        pub(crate) fn reach_second() {\n    generic(SqlEngine::Ora);\n}\n\
        pub(super) const fn super_second() {\n    generic(SqlEngine::Ora);\n}\n\
        pub async unsafe fn async_second() {\n    generic(SqlEngine::Ora);\n}\n\
        pub(in crate::live) extern \"C\" fn extern_second() {\n    generic(SqlEngine::Ora);\n}\n\
        fn wrapped(kind: SourceType) {\n    generic(sql(kind));\n}\n\
        #[test]\nfn ufcs() {\n    SqlEngine::second_database(SqlEngine::Ora, \"t\");\n}\n\
        #[test]\nfn turbofish() {\n    reach_generic::<u8>();\n}\n\
        fn reach_generic<T>() {\n    generic(SqlEngine::Ora);\n}\n\
        #[test]\nfn fn_value() {\n    [SqlEngine::Ora].iter().for_each(on_engine);\n}\n\
        fn on_engine(e: &SqlEngine) {\n    e.second_database(\"t\");\n}\n\
        #[test]\nfn through_impl() {\n    Holder::go();\n}\n\
        struct Holder;\nimpl Holder {\n    fn go() {\n        generic(SqlEngine::Ora);\n    }\n}\n\
        #[test]\nfn through_mod() {\n    inner::go();\n}\n\
        mod inner {\n    pub fn go() {\n        generic(SqlEngine::Ora);\n    }\n}\n\
        #[test]\nfn named_pg_helper_reaches_second() {\n    let _p = SqlEngine::Pg;\n    second_helper();\n}\n\
        fn second_helper() {\n    generic(SqlEngine::Ora);\n}\n\
        #[test]\nfn named_pg_helper_all() {\n    let _p = SourceType::Postgres;\n    generic(sql(pick_all()));\n}\n\
        fn pick_all() -> SourceType {\n    SourceType::ALL.into_iter().next().unwrap()\n}\n\
        #[test]\nfn named_pg_helper_stays_plain() {\n    let _p = SqlEngine::Pg;\n    plain_helper();\n}\n\
        fn plain_helper() {\n    generic(SqlEngine::Pg);\n}\n\
        #[test]\nfn across_files() {\n    cross_second();\n}\n\
        #[test]\nfn across_files_url() {\n    let _p = SqlEngine::Pg;\n    cross_url();\n}\n\
        #[test]\nfn across_files_plain() {\n    let _p = SqlEngine::Pg;\n    cross_plain();\n}\n";
    const CROSS_FILE: &str = "pub fn cross_second() {\n    generic(SqlEngine::Ora);\n}\n\
        pub fn cross_url() -> String {\n    two_url()\n}\n\
        pub fn cross_plain() {\n    generic(SqlEngine::Pg);\n}\n";
    let tree = Tree::from_sources(
        &[
            ("m".to_string(), template.to_string()),
            ("n".to_string(), CROSS_FILE.to_string()),
        ],
        &[],
    );
    let toward = tree.leading_to(&second_words(&table), SEAM_FNS);
    let need = |t: &str| services_needed(&tree, "m", t, &table, &variants, &toward);
    assert_eq!(
        need("generic_oracle"),
        ["svc-two"],
        "the Oracle wrapper of a second-database template needs the second service"
    );
    assert_eq!(
        need("generated_second"),
        ["svc-two"],
        "the generated cell names its engine as `sql(SourceType::X)` and needs the second service"
    );
    assert_eq!(
        need("passed_bare"),
        ["svc-two"],
        "a cell that hands the bare `SourceType::X` to a body that binds it needs the second service"
    );
    assert_eq!(
        need("bound"),
        ["svc-two"],
        "a test whose engine cannot be read needs every service of the table"
    );
    for looped in ["engine_loop", "engine_loop_named"] {
        assert_eq!(
            need(looped),
            ["svc-two"],
            "a test that loops over the engines and reaches `second_database` needs every service ({looped})"
        );
    }
    for helper in [
        "through_crate_fn",
        "through_super_fn",
        "through_async_fn",
        "through_extern_fn",
    ] {
        assert_eq!(
            need(helper),
            ["svc-two"],
            "a helper of any visibility or qualifier carries the call edge ({helper})"
        );
    }
    for evasion in [
        "ufcs",
        "turbofish",
        "fn_value",
        "through_impl",
        "through_mod",
        "named_pg_helper_reaches_second",
        "named_pg_helper_all",
    ] {
        assert_eq!(
            need(evasion),
            ["svc-two"],
            "a path call, a turbofish, a fn passed as a value, an impl or mod fn, and an engine reached through a helper the test does not name each reach the second service ({evasion})"
        );
    }
    for across in ["across_files", "across_files_url"] {
        assert_eq!(
            need(across),
            ["svc-two"],
            "a helper in another file carries the call edge ({across})"
        );
    }
    assert!(need("across_files_plain").is_empty());
    assert!(need("named_pg_helper_stays_plain").is_empty());
    assert!(need("generated_plain").is_empty());
    assert!(
        need("generic_pg").is_empty(),
        "a scratch database on the stand server needs no service"
    );
    assert_eq!(
        need("direct"),
        ["svc-two"],
        "the URL accessor alone needs the service"
    );
    assert!(need("generic_oracle_twin").is_empty() && need("missing").is_empty());
    for arm in [
        "SqlEngine::Ora => Some((SECOND, super::two_url)),",
        "SqlEngine::Ora => SECOND,",
        "_ => Some((\"svc-two\", super::two_url)),",
    ] {
        let src = format!(
            "SourceType::Oracle => LiveSource::Sql(SqlEngine::Ora),\n\
             fn second_service(self) -> Option<SecondService> {{\n        match self {{\n\
             \x20           SqlEngine::Pg => None,\n            {arm}\n        }}\n    }}\n"
        );
        assert!(
            std::panic::catch_unwind(|| second_database_services(&src)).is_err(),
            "a second_service arm that is not `None` or `Some((\"literal\", accessor))` is refused: {arm}"
        );
    }
}
