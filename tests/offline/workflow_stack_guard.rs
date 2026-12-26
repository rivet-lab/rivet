//! Every CI step starts its compose services through `stand_stacks up STACK`, judged on the parsed steps by stand_stacks (ADR-0043 H7).

use serde_yaml_ng::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const NIGHTLY: &str = ".github/workflows/nightly-live.yml";

/// The output of `python3 -m dev.release_oracle.stand_stacks ARGS`, which reads the CI files as parsed steps; the exit status is part of it.
fn stand_stacks(args: &[&str]) -> (bool, String) {
    let out = std::process::Command::new("python3")
        .args(["-m", "dev.release_oracle.stand_stacks"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run python3 -m dev.release_oracle.stand_stacks");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn no_ci_step_starts_a_compose_service_outside_a_stack() {
    let (ok, text) = stand_stacks(&["--self-test"]);
    assert!(
        ok,
        "stand_stacks --self-test failed: a CI step starts compose services by hand, an `up` names no stack, or a job uses a service it never started:\n{text}"
    );
}

/// One step that starts a stack or compose services, as `stand_stacks --callers` derives it from the parsed CI files.
pub(crate) struct Caller {
    pub file: String,
    pub job: String,
    pub index: usize,
    pub stack: Option<String>,
    pub via_action: bool,
}

/// The derived callers of this checkout.
pub(crate) fn callers() -> Vec<Caller> {
    let (ok, text) = stand_stacks(&["--callers"]);
    assert!(ok, "stand_stacks --callers failed:\n{text}");
    text.lines()
        .map(|line| {
            let cols: Vec<&str> = line.split('\t').collect();
            assert_eq!(cols.len(), 6, "a --callers row is not 6 columns: {line:?}");
            Caller {
                file: cols[0].to_string(),
                job: cols[1].to_string(),
                index: cols[2].parse().expect("a step index"),
                stack: (cols[3] != "-").then(|| cols[3].to_string()),
                via_action: cols[5] == "action",
            }
        })
        .collect()
}

type Site = (String, String, usize);

/// The steps that call `up STACK`, by a plain YAML parse of the workflows and composite actions and a text match; it shares no code with the reader.
fn plain_stack_sites() -> BTreeSet<Site> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut docs: Vec<(String, Value)> = Vec::new();
    for dir in [".github/workflows", ".github/actions"] {
        let mut stack = vec![root.join(dir)];
        while let Some(d) = stack.pop() {
            for entry in
                std::fs::read_dir(&d).unwrap_or_else(|e| panic!("read {}: {e}", d.display()))
            {
                let path = entry
                    .unwrap_or_else(|e| panic!("entry of {}: {e}", d.display()))
                    .path();
                let ext = path.extension().and_then(|e| e.to_str());
                if path.is_dir() {
                    stack.push(path);
                } else if matches!(ext, Some("yml" | "yaml")) {
                    let text = std::fs::read_to_string(&path)
                        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
                    let doc: Value = serde_yaml_ng::from_str(&text)
                        .unwrap_or_else(|e| panic!("parse {}: {e}", path.display()));
                    let rel = path
                        .strip_prefix(root)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .into_owned();
                    docs.push((rel, doc));
                }
            }
        }
    }
    let mut sites = BTreeSet::new();
    let mut skip: BTreeMap<String, String> = BTreeMap::new();
    let steps = |doc: &Value| -> Vec<(String, usize, Value)> {
        let jobs: Vec<(String, Value)> = match doc.get("jobs").and_then(Value::as_mapping) {
            Some(m) => m
                .iter()
                .map(|(k, v)| (k.as_str().unwrap_or_default().to_string(), v.clone()))
                .collect(),
            None => vec![(
                "runs".to_string(),
                doc.get("runs").cloned().unwrap_or(Value::Null),
            )],
        };
        jobs.into_iter()
            .flat_map(|(job, body)| {
                let list = body
                    .get("steps")
                    .and_then(Value::as_sequence)
                    .cloned()
                    .unwrap_or_default();
                list.into_iter()
                    .enumerate()
                    .map(move |(i, s)| (job.clone(), i, s))
            })
            .collect()
    };
    for (file, doc) in &docs {
        for (job, i, step) in steps(doc) {
            let run = step.get("run").and_then(Value::as_str).unwrap_or_default();
            if run.contains("stand_stacks up ") {
                sites.insert((file.clone(), job, i));
                let cond = step.get("if").and_then(Value::as_str).unwrap_or_default();
                let skipped = cond
                    .split("inputs.stack != '")
                    .nth(1)
                    .and_then(|r| r.split('\'').next());
                if let (Some(action), Some(value)) = (
                    file.strip_prefix(".github/actions/")
                        .and_then(|r| r.split('/').next()),
                    skipped,
                ) {
                    skip.insert(action.to_string(), value.to_string());
                }
            }
        }
    }
    for (file, doc) in &docs {
        for (job, i, step) in steps(doc) {
            let used = step.get("uses").and_then(Value::as_str).unwrap_or_default();
            let given = step
                .get("with")
                .and_then(|w| w.get("stack"))
                .and_then(Value::as_str);
            let none = used
                .strip_prefix("./.github/actions/")
                .and_then(|a| skip.get(a));
            if none.is_some_and(|value| given != Some(value.as_str())) {
                sites.insert((file.clone(), job, i));
            }
        }
    }
    sites
}

/// Refuses a read set that differs from the plain scan, and a plain scan that finds nothing (an equality of two empty sets compares nothing).
fn same_nonempty(read: &BTreeSet<Site>, plain: &BTreeSet<Site>) -> Result<(), String> {
    if plain.is_empty() {
        return Err(format!(
            "the plain YAML parse finds no stack call site, so this equality is a vacuous guard (reader: {})",
            read.len()
        ));
    }
    if read != plain {
        return Err(format!(
            "the reader derived {} stack call sites, a plain YAML parse finds {}: {:?}",
            read.len(),
            plain.len(),
            read.symmetric_difference(plain).collect::<Vec<_>>()
        ));
    }
    Ok(())
}

#[test]
fn every_derived_caller_starts_a_named_stack() {
    let rows = callers();
    let read: BTreeSet<Site> = rows
        .iter()
        .map(|r| (r.file.clone(), r.job.clone(), r.index))
        .collect();
    if let Err(e) = same_nonempty(&read, &plain_stack_sites()) {
        panic!("{e}");
    }
    let hand: Vec<String> = rows
        .iter()
        .filter(|r| r.stack.is_none())
        .map(|r| format!("{}: {} step {}", r.file, r.job, r.index + 1))
        .collect();
    assert!(
        hand.is_empty(),
        "steps that start compose services with no stack: {hand:?}"
    );
}

#[test]
fn an_equality_of_two_empty_site_sets_is_refused_as_vacuous() {
    let one = BTreeSet::from([("w.yml".to_string(), "j".to_string(), 0)]);
    let none = BTreeSet::new();
    assert!(same_nonempty(&one, &one).is_ok());
    assert!(same_nonempty(&none, &none).is_err_and(|e| e.contains("vacuous")));
    assert!(same_nonempty(&one, &none).is_err_and(|e| e.contains("vacuous")));
    assert!(same_nonempty(&none, &one).is_err_and(|e| e.contains("derived 0")));
}

const STACK_FILES: [&str; 2] = [".github/actions/live-stack/action.yml", NIGHTLY];

/// What is wrong with how `text` waits for services and applies seeds: a shell polling loop (waiting is
/// `python3 -m dev.pytools.stand_wait`, which fails when a service never answered), a psql file run that goes
/// on after an error, a sqlcmd that exits 0 after one. The loop that waits for the background `docker compose up`
/// to leave its exit code (`compose.rc`) checks that code itself and is not one of them.
fn stack_problems(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.starts_with('#'))
        .collect();
    let mut out = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        if line.contains("for i in $(seq") && !line.contains("compose.rc") {
            out.push(format!(
                "a shell polling loop (use `python3 -m dev.pytools.stand_wait`): {line}"
            ));
        }
        if line.contains("psql ") && line.contains(" -f ") && !line.contains("ON_ERROR_STOP=1") {
            out.push(format!(
                "psql applies a file without -v ON_ERROR_STOP=1: {line}"
            ));
        }
        let statement = if line.ends_with('\\') {
            format!("{line} {}", lines.get(i + 1).unwrap_or(&""))
        } else {
            (*line).to_string()
        };
        if statement.contains("sqlcmd")
            && (statement.contains(" -i ") || statement.contains(" -Q "))
            && !statement.contains(" -b ")
        {
            out.push(format!("sqlcmd without -b exits 0 after an error: {line}"));
        }
    }
    out
}

#[test]
fn a_service_that_never_came_up_or_a_seed_that_failed_fails_the_step() {
    for path in STACK_FILES {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        let problems = stack_problems(&text);
        assert!(
            problems.is_empty(),
            "{path}: {} problem(s), the first: {}",
            problems.len(),
            problems[0]
        );
    }
}

#[test]
fn the_stack_waits_through_the_python_tool() {
    for path in STACK_FILES {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        assert!(
            text.contains("python3 -m dev.pytools.stand_wait"),
            "{path} no longer waits for its services through dev.pytools.stand_wait"
        );
    }
}

#[test]
fn the_stack_check_goes_red_on_each_spelling_it_guards() {
    assert_eq!(
        stack_problems("for i in $(seq 1 30); do pg_isready && break || sleep 2; done").len(),
        1,
        "a polling loop passed"
    );
    assert!(
        stack_problems(
            "for i in $(seq 1 600); do [ -f \"$RUNNER_TEMP/compose.rc\" ] && break; sleep 2; done"
        )
        .is_empty()
    );
    assert_eq!(
        stack_problems("psql -h h -d d -f seed.sql").len(),
        1,
        "psql -f without ON_ERROR_STOP passed"
    );
    assert!(stack_problems("psql -h h -d d -v ON_ERROR_STOP=1 -f seed.sql").is_empty());
    assert_eq!(
        stack_problems("sqlcmd -S s -C -i init.sql").len(),
        1,
        "sqlcmd -i without -b passed"
    );
    assert_eq!(
        stack_problems("sqlcmd -S s -C -Q 'CREATE DATABASE d'").len(),
        1,
        "sqlcmd -Q without -b passed"
    );
    assert!(stack_problems("sqlcmd -S s -C -b -i init.sql").is_empty());
    assert_eq!(
        stack_problems("docker compose exec -T mssql sqlcmd \\\n  -S s -C -i init.sql").len(),
        1,
        "a continued sqlcmd line passed"
    );
    assert!(
        stack_problems("# for i in $(seq 1 3); do x; done").is_empty(),
        "a comment was graded"
    );
}
