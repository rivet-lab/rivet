//! Each flock-backed nextest test-group names exactly the live tests that take its flock.

use std::collections::BTreeSet;

use super::live_call_graph::{Tree, ident, mentioned_names};

/// (test-group, the call that takes its cross-process flock)
const GROUPS: &[(&str, &str)] = &[
    ("toxiproxy", "toxiproxy_guard()"),
    ("mssql_cdc", "cross_process_serial(\"mssql_cdc\")"),
    ("oracle_cdc", "cross_process_serial(\"oracle_cdc\")"),
    ("mysql_replica", "cross_process_serial(\"mysql_replica\")"),
    ("pgbouncer", "pgbouncer_alone()"),
];

/// A top-level fn of a test source file.
struct Item {
    module: String,
    name: String,
    is_test: bool,
    calls: String,
}

/// Every top-level fn of one source text, with its comment-free body below the signature line.
fn items_of(stem: &str, text: &str) -> Vec<Item> {
    let mut out = Vec::new();
    let mut lines = text.lines();
    let mut test_next = false;
    while let Some(line) = lines.next() {
        if line.trim() == "#[test]" {
            test_next = true;
            continue;
        }
        let sig = ["fn ", "pub fn ", "pub(crate) fn ", "async fn "]
            .iter()
            .find_map(|k| line.strip_prefix(k));
        let Some(sig) = sig else {
            if !line.trim_start().starts_with("#[") {
                test_next = false;
            }
            continue;
        };
        let name = sig.split(['(', '<']).next().unwrap().trim().to_string();
        let mut calls = String::new();
        if !line.ends_with('}') {
            for l in lines.by_ref() {
                if l == "}" {
                    break;
                }
                if !l.trim_start().starts_with("//") {
                    calls.push_str(l);
                    calls.push('\n');
                }
            }
        }
        out.push(Item {
            module: stem.to_string(),
            name,
            is_test: std::mem::take(&mut test_next),
            calls,
        });
    }
    out
}

/// Every top-level fn under `dir`.
fn items_in(root: &std::path::Path, dir: &str) -> Vec<Item> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(root.join(dir))
        .unwrap_or_else(|e| panic!("read {dir}: {e}"))
        .flatten()
    {
        let p = e.path();
        let (Some(stem), Some("rs")) = (
            p.file_stem().and_then(|s| s.to_str()),
            p.extension().and_then(|s| s.to_str()),
        ) else {
            continue;
        };
        let text = std::fs::read_to_string(&p).expect("read a test source");
        out.extend(items_of(stem, &text));
    }
    out
}

/// The text one test runs: its own statements and the fns they reach.
struct CellText {
    name: String,
    own: String,
    reached: Vec<usize>,
}

impl CellText {
    /// True when the cell's own text holds `needle` or any fn it reaches is one of `holding`.
    fn holds(&self, needle: &str, holding: &std::collections::HashSet<usize>) -> bool {
        self.own.contains(needle) || self.reached.iter().any(|f| holding.contains(f))
    }
}

/// One [`CellText`] per `#[test]` of `items`, `module::test` named, over the fns of `tree`.
fn cell_texts(items: &[Item], tree: &Tree, arms: &[(String, String)]) -> Vec<CellText> {
    items
        .iter()
        .filter(|i| i.is_test)
        .map(|i| {
            let (own, dispatch) = cell_body(items, i, arms);
            let stop: Vec<&str> = dispatch.iter().map(String::as_str).collect();
            CellText {
                name: format!("{}::{}", i.module, i.name),
                reached: tree.reached_from_text(&i.module, &own, &stop),
                own,
            }
        })
        .collect()
}

/// The live suite read once: its top-level fns, the call graph and the engine arms.
struct Live {
    items: Vec<Item>,
    tree: Tree,
    arms: Vec<(String, String)>,
}

impl Live {
    /// The suite under `root`.
    fn load(root: &std::path::Path) -> Self {
        Self {
            items: items_in(root, "tests/live"),
            tree: Tree::read(root),
            arms: engine_arms(root),
        }
    }

    /// `module::test` for every `#[test]` under tests/live whose text holds `call`.
    fn holding(&self, call: &str) -> BTreeSet<String> {
        let holding = self.tree.fns_holding(call);
        cell_texts(&self.items, &self.tree, &self.arms)
            .into_iter()
            .filter(|c| c.holds(call, &holding))
            .map(|c| c.name)
            .collect()
    }

    /// `module::test` for every `#[test]` under tests/live.
    fn names(&self) -> Vec<String> {
        self.items
            .iter()
            .filter(|i| i.is_test)
            .map(|i| format!("{}::{}", i.module, i.name))
            .collect()
    }
}

/// `(SourceType variant, the LiveSource pattern it maps to)`, read from `LiveSource::of` in tests/common/sql_engine.rs.
fn engine_arms(root: &std::path::Path) -> Vec<(String, String)> {
    let text = std::fs::read_to_string(root.join("tests/common/sql_engine.rs"))
        .expect("read tests/common/sql_engine.rs");
    let arms: Vec<(String, String)> = text
        .lines()
        .filter_map(|l| l.trim().strip_prefix("SourceType::"))
        .filter_map(|l| l.split_once(" => LiveSource::"))
        .map(|(v, pat)| {
            (
                v.to_string(),
                format!("LiveSource::{}", pat.trim_end_matches(',')),
            )
        })
        .collect();
    assert!(
        arms.len() >= 2,
        "found {arms:?} — the LiveSource::of scan is broken"
    );
    arms
}

/// The lines of the `pat` arm of `calls`, from its head to the next arm or `cfg` line; `None` when `calls` has no such arm.
fn arm_of(calls: &str, pat: &str) -> Option<String> {
    let start = calls.find(&format!("{pat} =>"))?;
    Some(
        calls[start..]
            .lines()
            .enumerate()
            .take_while(|(n, l)| {
                *n == 0
                    || !["LiveSource::", "#[cfg"]
                        .iter()
                        .any(|k| l.trim_start().starts_with(k))
            })
            .map(|(_, l)| format!("{l}\n"))
            .collect(),
    )
}

/// The text a generated cell runs itself: its own statements and its tail call's arm for the cell's engine, or, for a body with no arm, the body and the arm of each per-engine table of its module it calls, with the fns whose arm was cut out of them; any other test's own body.
fn cell_body(items: &[Item], cell: &Item, arms: &[(String, String)]) -> (String, Vec<String>) {
    let own = || (cell.calls.clone(), vec![]);
    let call: String = cell.calls.split_whitespace().collect();
    let tail = call.trim_end_matches(';').rsplit(';').next().unwrap_or("");
    let Some((name, args)) = tail.split_once('(') else {
        return own();
    };
    let Some(variant) = args
        .strip_suffix(')')
        .and_then(|a| a.trim_end_matches(',').rsplit(',').next())
        .and_then(|a| a.strip_prefix("SourceType::"))
    else {
        return own();
    };
    let Some(body) = items
        .iter()
        .find(|i| !i.is_test && i.module == cell.module && i.name == name)
    else {
        return own();
    };
    let Some(pat) = arms.iter().find(|(v, _)| v == variant).map(|(_, p)| p) else {
        return (cell.calls.clone() + &body.calls, vec![name.to_string()]);
    };
    if let Some(arm) = arm_of(&body.calls, pat) {
        return (cell.calls.clone() + &arm, vec![name.to_string()]);
    }
    let called = mentioned_names(&body.calls);
    let mut text = cell.calls.clone() + &body.calls;
    let mut cut = vec![name.to_string()];
    for table in items.iter().filter(|i| {
        !i.is_test && i.module == cell.module && i.name != name && called.contains(i.name.as_str())
    }) {
        if let Some(arm) = arm_of(&table.calls, pat) {
            text.push_str(&arm);
            cut.push(table.name.clone());
        }
    }
    (text, cut)
}

/// Every `pub fn` of tests/common/toxi.rs that changes the admin API's state: all but the guard.
fn toxi_mutators(root: &std::path::Path) -> BTreeSet<String> {
    let text = std::fs::read_to_string(root.join("tests/common/toxi.rs")).expect("toxi.rs");
    let out: BTreeSet<String> = text
        .lines()
        .filter_map(|l| l.strip_prefix("pub fn "))
        .filter_map(|l| l.split_once('(').map(|(n, _)| n.to_string()))
        .filter(|n| n != "toxiproxy_guard")
        .collect();
    assert!(out.len() >= 6, "found {out:?} — the toxi.rs scan is broken");
    out
}

/// `module::test` for every live test whose text reaches a toxi mutator, directly or through a helper fn of any file.
fn mutator_users(root: &std::path::Path) -> BTreeSet<String> {
    let mutators = toxi_mutators(root);
    let tree = Tree::read(root);
    items_in(root, "tests/live")
        .iter()
        .filter(|i| i.is_test)
        .filter(|i| {
            tree.reached(&i.module, &i.name, &[])
                .is_some_and(|(own, reached)| {
                    let words = tree.words_of(&reached);
                    mentioned_names(own)
                        .iter()
                        .chain(words.iter())
                        .any(|w| mutators.contains(*w))
                })
        })
        .map(|i| format!("{}::{}", i.module, i.name))
        .collect()
}

/// `module::test` for every `#[test]` under tests/live whose text holds `call`.
fn guard_users(root: &std::path::Path, call: &str) -> BTreeSet<String> {
    Live::load(root).holding(call)
}

/// `module::test` for every `test(=…)` in the override that assigns `test-group = '<group>'`.
fn grouped(toml: &str, group: &str) -> BTreeSet<String> {
    let assign = format!("test-group = '{group}'");
    let block = toml
        .split("[[profile.default.overrides]]")
        .find(|b| b.contains(&assign))
        .unwrap_or_else(|| panic!("no override assigns the {group} test-group"));
    block
        .split("test(=")
        .skip(1)
        .map(|s| s.split(')').next().unwrap().to_string())
        .collect()
}

#[test]
fn every_flock_test_group_names_every_flock_user_and_nothing_else() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    for (group, call) in GROUPS {
        let mut users = guard_users(&root, call);
        if *group == "toxiproxy" {
            users.extend(mutator_users(&root));
        }
        assert!(
            users.len() >= 2,
            "found {} `{call}` users — the scan is broken",
            users.len()
        );
        assert_eq!(
            grouped(&toml, group),
            users,
            "a test that takes `{call}` must sit in the `{group}` test-group (.config/nextest.toml), \
             or it waits on the flock inside its own timeout, holding a runner slot"
        );
        assert!(
            toml.contains(&format!("{group} = {{ max-threads = 1 }}")),
            "the `{group}` test-group must run one test at a time: its users share one flock"
        );
    }
}

/// No macro or closure-holding static of the live suite wraps a flock call or a toxi mutator, for the closure follows fns by name and has no node for them.
#[test]
fn no_macro_or_fn_pointer_static_wraps_a_flock_or_toxi_call() {
    let root = super::nonvacuity::repo_root();
    let mut seam: BTreeSet<String> = GROUPS
        .iter()
        .map(|(_, call)| ident(call))
        .chain(toxi_mutators(&root))
        .collect();
    seam.insert("toxiproxy_guard".to_string());
    let names: std::collections::HashSet<&str> = seam.iter().map(String::as_str).collect();
    let tree = Tree::read(&root);
    let hidden = tree.opaque_mentioning(&names);
    assert_eq!(
        hidden,
        Vec::<&str>::new(),
        "a `macro_rules!` or a fn-pointer static that takes a flock or changes toxiproxy state hides it from the test-group scan; write a fn"
    );
}

/// A flock or a toxi mutator reached through a helper, in the cell's own file or another, from any cell, with or without a dispatch arm, is seen.
#[test]
fn the_flock_scan_follows_helpers_through_files_arms_and_cells_without_an_arm() {
    let live = "fn dispatch(kind: SourceType) {\n    match LiveSource::of(kind) {\n\
        LiveSource::Sql(SqlEngine::Pg) => {\n        pg_helper();\n    }\n\
        LiveSource::Sql(SqlEngine::Mysql) => {\n        plain_helper();\n    }\n    }\n}\n\
        fn pg_helper() {\n    deep();\n}\n\
        fn deep() {\n    let _s = cross_process_serial(\"mssql_cdc\");\n}\n\
        fn plain_helper() {\n}\n\
        #[test]\nfn pg_cell() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    dispatch(SourceType::Postgres);\n}\n\
        #[test]\nfn mysql_cell() {\n    let _driven = Driven::stack(SourceType::Mysql);\n    dispatch(SourceType::Mysql);\n}\n\
        fn whole() {\n    far_away();\n}\n\
        #[test]\nfn no_arm_cell() {\n    whole();\n}\n\
        #[test]\nfn direct_cell() {\n    whole();\n    toxi_disable(\"p\");\n}\n\
        fn table(kind: SourceType) -> Box<dyn Any> {\n    match LiveSource::of(kind) {\n\
        LiveSource::Sql(SqlEngine::Pg) => Box::new(()),\n\
        LiveSource::Sql(SqlEngine::Mysql) => Box::new(cross_process_serial(\"mssql_cdc\")),\n    }\n}\n\
        fn by_table(kind: SourceType) {\n    let _held = table(kind);\n    plain_helper();\n}\n\
        #[test]\nfn pg_table_cell() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    by_table(SourceType::Postgres);\n}\n\
        #[test]\nfn mysql_table_cell() {\n    let _driven = Driven::stack(SourceType::Mysql);\n    by_table(SourceType::Mysql);\n}\n";
    let other = "pub fn far_away() {\n    let _s = cross_process_serial(\"mssql_cdc\");\n}\n";
    let tree = Tree::from_sources(
        &[
            ("m".to_string(), live.to_string()),
            ("n".to_string(), other.to_string()),
        ],
        &[],
    );
    let arms = vec![
        (
            "Postgres".to_string(),
            "LiveSource::Sql(SqlEngine::Pg)".to_string(),
        ),
        (
            "Mysql".to_string(),
            "LiveSource::Sql(SqlEngine::Mysql)".to_string(),
        ),
    ];
    let texts = cell_texts(&items_of("m", live), &tree, &arms);
    const FLOCK: &str = "cross_process_serial(\"mssql_cdc\")";
    let holding = tree.fns_holding(FLOCK);
    let flock = |cell: &str| {
        texts
            .iter()
            .find(|c| c.name == cell)
            .is_some_and(|c| c.holds(FLOCK, &holding))
    };
    assert!(
        flock("m::pg_cell"),
        "a flock two helpers below the arm is seen"
    );
    assert!(
        !flock("m::mysql_cell"),
        "another engine's arm is not charged to the cell"
    );
    assert!(
        flock("m::no_arm_cell"),
        "a cell with no arm reaches a flock in another file"
    );
    assert!(
        flock("m::mysql_table_cell"),
        "a flock in the cell's arm of a per-engine table its body calls is seen"
    );
    assert!(
        !flock("m::pg_table_cell"),
        "another engine's arm of a per-engine table is not charged to the cell"
    );
}

/// A live test that changes the Toxiproxy admin state holds the suite-wide guard.
#[test]
fn every_toxi_mutating_test_holds_the_guard() {
    let root = super::nonvacuity::repo_root();
    let holders = guard_users(&root, "toxiproxy_guard()");
    let bare: Vec<String> = mutator_users(&root).difference(&holders).cloned().collect();
    assert!(
        bare.is_empty(),
        "these tests call a toxi mutator without `toxiproxy_guard()` and can delete a toxic another test armed: {bare:?}"
    );
}

/// Every cell nextest runs alone names a live test that exists.
#[test]
fn every_exclusive_cell_names_a_live_test() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    let live: BTreeSet<String> = Live::load(&root).names().into_iter().collect();
    let named: BTreeSet<String> = toml
        .split("[[profile.default.overrides]]")
        .filter(|b| b.contains("threads-required = 'num-test-threads'"))
        .flat_map(|b| b.split("test(=").skip(1))
        .map(|s| s.split(')').next().unwrap().to_string())
        .collect();
    assert_ne!(
        named,
        BTreeSet::new(),
        "no exclusive cell found — the scan is broken"
    );
    assert!(
        named.is_subset(&live),
        "an exclusive nextest cell names no live test (renamed?): {:?}",
        named.difference(&live).collect::<Vec<_>>()
    );
}

/// Every `retries` setting of the file that is not the literal `retries = 0`.
fn retrying_lines(toml: &str) -> Vec<String> {
    toml.lines()
        .map(str::trim)
        .filter(|l| l.starts_with("retries") && l.replace(' ', "") != "retries=0")
        .map(str::to_string)
        .collect()
}

#[test]
fn no_nextest_profile_retries_a_failed_test() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    assert_eq!(
        retrying_lines(&toml),
        Vec::<String>::new(),
        "a retried test reads green after failing once"
    );
    assert!(
        toml.matches("retries = 0").count() >= 2,
        "the default and pr profiles pin retries = 0"
    );
    assert_eq!(
        retrying_lines(
            "[profile.ci]\nretries = 1\n[profile.x]\nretries = { backoff = \"fixed\", count = 2 }\n"
        )
        .len(),
        2,
        "a numeric or table retries is named"
    );
}

/// `(header, body)` of every table of the file, in order.
fn tables(toml: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for line in toml.lines() {
        if line.starts_with('[') {
            out.push((line.trim().to_string(), String::new()));
        } else if let Some((_, body)) = out.last_mut() {
            body.push_str(line);
            body.push('\n');
        }
    }
    out
}

/// Headers of the overrides outside the default profile that set a `slow-timeout`.
fn shadowing_budgets(toml: &str) -> Vec<String> {
    tables(toml)
        .into_iter()
        .filter(|(h, b)| {
            h.starts_with("[[profile.")
                && h.ends_with(".overrides]]")
                && h != "[[profile.default.overrides]]"
                && b.contains("slow-timeout")
        })
        .map(|(h, _)| h)
        .collect()
}

/// `period * terminate-after` in seconds of a `slow-timeout = { period = "<n>s", terminate-after = <k> }` line.
fn budget_secs(body: &str) -> Option<u64> {
    let line = body.lines().find(|l| l.starts_with("slow-timeout"))?;
    let num = |key: &str| -> Option<u64> {
        let rest = line.split(key).nth(1)?;
        rest.trim_start_matches([' ', '=', '"'])
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .ok()
    };
    Some(num("period")? * num("terminate-after")?)
}

#[test]
fn a_per_test_budget_is_declared_once_in_the_default_profile() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    assert_eq!(
        shadowing_budgets(&toml),
        Vec::<String>::new(),
        "an override outside the default profile that sets slow-timeout wins over every budget the default profile declares \
         (the pr profile's `all()` capped the Oracle no-debris matrix at 1200 s); set the profile's own slow-timeout instead"
    );
    let pr = tables(&toml)
        .into_iter()
        .find(|(h, _)| h == "[profile.pr]")
        .expect("the pr profile")
        .1;
    assert!(
        budget_secs(&pr).is_some_and(|s| s >= 1200),
        "the pr profile declares its own slow-timeout, at least the 1200 s every live test had"
    );
    assert_eq!(
        shadowing_budgets(
            "[[profile.pr.overrides]]\nfilter = 'all()'\nslow-timeout = { period = \"300s\", terminate-after = 4 }\n"
        ),
        vec!["[[profile.pr.overrides]]".to_string()],
        "a pr override that sets slow-timeout is named"
    );
}

#[test]
fn every_live_suite_test_gets_the_pr_budget_unless_an_earlier_override_names_a_larger_one() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    let budgets: Vec<(String, u64)> = tables(&toml)
        .into_iter()
        .filter(|(h, b)| h == "[[profile.default.overrides]]" && b.contains("slow-timeout"))
        .filter_map(|(_, b)| Some((b.lines().next()?.to_string(), budget_secs(&b)?)))
        .collect();
    let (last_filter, last_secs) = budgets
        .last()
        .expect("a default override sets slow-timeout");
    assert_eq!(
        last_filter, "filter = 'binary(live_suite)'",
        "the last default override that sets slow-timeout is the one for the whole live suite: nextest takes the first \
         match per setting, so a catch-all placed earlier would cap every larger budget below it"
    );
    let pr = tables(&toml)
        .into_iter()
        .find(|(h, _)| h == "[profile.pr]")
        .and_then(|(_, b)| budget_secs(&b))
        .expect("the pr profile budget");
    assert!(
        *last_secs >= pr,
        "the hosted gate runs the default profile: a live test has {last_secs} s there and {pr} s under the pr profile"
    );
}

/// Slowest measured run of one engine's no-debris matrix test, seconds (nightly gate 2026-11-13: Oracle 1178 s).
const NO_DEBRIS_MATRIX_MEASURED_SECS: u64 = 1178;

#[test]
fn every_no_debris_matrix_engine_has_a_budget_over_its_measured_run() {
    let root = super::nonvacuity::repo_root();
    let toml = std::fs::read_to_string(root.join(".config/nextest.toml")).expect("nextest.toml");
    let (_, block) = tables(&toml)
        .into_iter()
        .find(|(h, b)| {
            h == "[[profile.default.overrides]]"
                && b.contains(
                    "property_no_debris_after_stop::no_debris_and_an_equal_rerun_after_every_stop_",
                )
        })
        .expect("an override declares the no-debris matrix budget");
    let pattern = block
        .split("test(/")
        .nth(1)
        .and_then(|s| s.split("/)").next())
        .expect("the override filters the matrix by a regex");
    let re = regex::Regex::new(pattern).expect("the filter regex");
    let engines: Vec<String> = Live::load(&root)
        .names()
        .into_iter()
        .filter(|n| re.is_match(n))
        .collect();
    assert!(
        engines.len() >= 5,
        "the no-debris budget filter matches {engines:?}: one test per engine"
    );
    let secs = budget_secs(&block).expect("the no-debris override sets slow-timeout");
    assert!(
        secs >= 3 * NO_DEBRIS_MATRIX_MEASURED_SECS,
        "the no-debris matrix budget {secs} s is under 3x its slowest measured run {NO_DEBRIS_MATRIX_MEASURED_SECS} s"
    );
}
