//! Every command of the binary is in an operator journey, and every journey runs what its user pages show (ADR-0043 H15).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use rivet::capability_for_tests::{CapabilityCell, capability_cells};
use rivet::cli_for_tests::Leaf;
use rivet::config::SourceType;

use crate::doc_commands_guard::{parsed_commands_of, user_pages};
use crate::journey_registry::{
    Exit, Journey, Mutation, Parsed, REGISTRY, Start, Step, Unhappy, read,
};

/// The text of the committed registry.
fn committed_text() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(REGISTRY);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {REGISTRY}: {e}"))
}

/// The committed registry, typed.
fn committed() -> Vec<Journey> {
    read(&committed_text()).unwrap_or_else(|e| panic!("{REGISTRY}: {e}"))
}

/// The leaf commands no journey runs.
fn leaves_outside(journeys: &[Journey]) -> Vec<&'static str> {
    Leaf::ALL
        .iter()
        .filter(|leaf| {
            !journeys
                .iter()
                .flat_map(Journey::commands)
                .any(|c| c.parsed.leaf == **leaf)
        })
        .map(|leaf| leaf.path())
        .collect()
}

/// Whether a page's commands show `wanted`: the same leaf with at least its arguments.
fn shown(on_pages: &[Parsed], wanted: &Parsed) -> bool {
    on_pages
        .iter()
        .any(|c| c.leaf == wanted.leaf && wanted.args.is_subset(&c.args))
}

/// The engines the capability seam gives a journey.
fn engines(cells: &[CapabilityCell], journey: &Journey) -> BTreeSet<&'static str> {
    cells
        .iter()
        .map(|c| c.engine)
        .filter(|engine| {
            journey.needs.iter().all(|need| {
                cells
                    .iter()
                    .any(|c| c.engine == *engine && c.capability == *need && c.refusal.is_none())
            })
        })
        .collect()
}

/// The live file the generated cells of the walked journeys are in.
const CELLS: &str = "tests/live/journeys.rs";
/// The line that opens the generated region, as `dev/pytools/generated_regions.py` lists it.
const BEGIN: &str = "// @generated begin: RIVET_JOURNEY_CELLS_WRITE=1 cargo test --test offline_suite journey_registry";
/// The line that closes it.
const END: &str = "// @generated end";

/// The cells of every journey: one `#[test]` per engine the seam gives it, one alone for a journey that reads no source.
fn cells_text(journeys: &[Journey], cells: &[CapabilityCell]) -> String {
    let manifest = include_str!("../../Cargo.toml");
    let features = manifest.split("\n[features]").nth(1);
    let features = features.and_then(|after| after.split("\n[").next());
    let features = features.unwrap_or_else(|| panic!("Cargo.toml has no [features] table"));
    let mut out = String::new();
    for journey in journeys {
        let start = journey.start();
        let start = start.unwrap_or_else(|| panic!("{}: no walk; name its `Start`", journey.id));
        if start == Start::Nothing {
            let id = &journey.id;
            out.push_str(&format!(
                "#[test]\n#[ignore = \"live: the built binary alone\"]\nfn {id}() {{\n    walk_the_binary(\"{id}\")\n}}\n\n"
            ));
            continue;
        }
        let given = engines(cells, journey);
        let broken = (start != Start::Stream).then_some(("_broken", "walk_the_breakages"));
        let walks = [("", "walk")].into_iter().chain(broken).collect::<Vec<_>>();
        for kind in SourceType::ALL {
            let (id, key) = (&journey.id, kind.key_name());
            if !given.contains(key) {
                continue;
            }
            let feature = features.contains(&format!("\n{key} = ["));
            let feature = feature.then(|| format!("#[cfg(feature = \"{key}\")]\n"));
            let feature = feature.unwrap_or_default();
            for (name, walk) in &walks {
                out.push_str(&format!(
                    "{feature}#[test]\n#[ignore = \"live: requires docker compose stand\"]\nfn {id}{name}_{key}() {{\n    {walk}(\"{id}\", SourceType::{kind:?})\n}}\n\n"
                ));
            }
        }
    }
    out
}

/// `text` with everything after the region's begin line replaced by `cells` and the end line.
fn with_cells(text: &str, cells: &str) -> String {
    let hand = text.split(BEGIN).next().unwrap_or(text).trim_end();
    format!("{hand}\n\n{BEGIN}\n\n{cells}{END}\n")
}

#[test]
fn every_journey_has_its_generated_cells() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(CELLS);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {CELLS}: {e}"));
    let want = with_cells(&text, &cells_text(&committed(), &capability_cells()));
    if std::env::var("RIVET_JOURNEY_CELLS_WRITE").as_deref() == Ok("1") {
        std::fs::write(&path, &want).unwrap_or_else(|e| panic!("write {CELLS}: {e}"));
        return;
    }
    assert!(
        text == want,
        "the cells of {CELLS} are not what {REGISTRY} and the capability seam make: \
         RIVET_JOURNEY_CELLS_WRITE=1 cargo test --test offline_suite journey_registry"
    );
}

/// What is wrong with a journey's `needs:` and `owed:` against the capability seam.
fn seam_problems(cells: &[CapabilityCell], journey: &Journey) -> Vec<String> {
    let id = &journey.id;
    let mut out: Vec<String> = journey
        .needs
        .iter()
        .filter(|need| !cells.iter().any(|c| c.capability == **need))
        .map(|need| format!("{id}: `needs: {need}` is no capability"))
        .collect();
    if engines(cells, journey).is_empty() {
        out.push(format!("{id}: no engine supports {:?}", journey.needs));
    }
    for owed in &journey.owed {
        let refused = cells
            .iter()
            .any(|c| c.engine == owed.engine && c.capability == owed.needs && c.refusal.is_some());
        if !refused || !journey.needs.contains(&owed.needs) {
            out.push(format!(
                "{id}: {} is owed {} (asked {}), and the seam refuses it no more; delete the entry",
                owed.engine, owed.needs, owed.asked
            ));
        }
    }
    out
}

/// Whether the journey runs the command an unhappy path happens at.
fn runs_step(journey: &Journey, path: &Unhappy) -> bool {
    journey
        .commands()
        .iter()
        .any(|c| c.parsed.leaf == path.cmd.parsed.leaf)
}

#[test]
fn every_command_is_in_a_journey() {
    let outside = leaves_outside(&committed());
    assert_eq!(
        outside,
        Vec::<&str>::new(),
        "commands no journey of {REGISTRY} runs; add each to the journey of the page that documents it"
    );
}

#[test]
fn every_journey_runs_what_its_pages_show() {
    let user: BTreeSet<String> = user_pages().into_iter().collect();
    let mut pages: BTreeMap<String, Vec<Parsed>> = BTreeMap::new();
    let mut bad = Vec::new();
    for journey in committed() {
        for page in &journey.docs {
            if !user.contains(page) {
                bad.push(format!(
                    "{}: {page} is no user page of docs/SUMMARY.md",
                    journey.id
                ));
            } else if !pages.contains_key(page) {
                pages.insert(page.clone(), parsed_commands_of(page));
            }
        }
        let on_pages: Vec<Parsed> = journey
            .docs
            .iter()
            .filter_map(|p| pages.get(p))
            .flatten()
            .cloned()
            .collect();
        for cmd in journey.commands_and_remedies() {
            if !shown(&on_pages, &cmd.parsed) {
                bad.push(format!(
                    "{}: `rivet {}` is on none of {:?}",
                    journey.id, cmd.text, journey.docs
                ));
            }
        }
    }
    assert_eq!(bad, Vec::<String>::new());
}

#[test]
fn every_journey_has_an_engine_and_every_owed_engine_is_still_refused() {
    let cells = capability_cells();
    let bad: Vec<String> = committed()
        .iter()
        .flat_map(|j| seam_problems(&cells, j))
        .collect();
    assert_eq!(bad, Vec::<String>::new());
}

/// What a walk leaves open: a change no command follows, or a last command that does not end well.
fn left_open(name: &str, walk: &[&Step]) -> Vec<String> {
    let mut out = Vec::new();
    for pair in walk.windows(2) {
        match pair {
            [Step::Source(a), Step::Source(b)] => {
                out.push(format!("{name}: no command between {a:?} and {b:?}"));
            }
            [Step::Edit(a), Step::Edit(b)] => {
                out.push(format!("{name}: no command between {a:?} and {b:?}"));
            }
            _ => {}
        }
    }
    match walk.last() {
        Some(Step::Cli { exit: Exit::Ok, .. }) => {}
        other => out.push(format!(
            "{name}: ends with {other:?}, not a command that exits 0"
        )),
    }
    out
}

#[test]
fn every_walk_ends_with_a_command_that_exits_0() {
    let bad: Vec<String> = committed()
        .iter()
        .flat_map(Journey::walks)
        .flat_map(|(name, walk)| left_open(&name, &walk))
        .collect();
    assert_eq!(bad, Vec::<String>::new());
}

#[test]
fn every_walk_and_every_unhappy_path_is_listed_once() {
    let mut walks = BTreeSet::new();
    for journey in &committed() {
        for (name, _) in journey.walks() {
            assert!(walks.insert(name.clone()), "{name} is listed twice");
        }
        let mut paths = BTreeSet::new();
        for path in &journey.unhappy {
            let (id, step) = (&journey.id, path.cmd.parsed.leaf.path());
            let code = match path.mutation {
                Mutation::Refuse(code) => code.id,
                Mutation::Kill => "killed",
            };
            assert!(
                runs_step(journey, path),
                "{id}: an unhappy path at `{step}`, which the journey does not run"
            );
            assert!(
                paths.insert((step, code)),
                "{id}: {code} at `{step}` is listed twice, again after step {}",
                path.after
            );
        }
    }
}

/// A registry of one journey whose steps are `steps`.
fn one(steps: &str) -> String {
    format!("journeys:\n  - {{ id: j, docs: [d], needs: [], steps: [{steps}] }}\n")
}

#[test]
fn a_step_the_binary_cannot_run_is_refused_by_name() {
    let flag = read(&one("{ cli: 'plan --config {config} --annotate-wave' }")).unwrap_err();
    assert!(
        flag.starts_with("j: step 1: ") && flag.contains("--annotate-wave"),
        "{flag}"
    );
    let slot = read(&one("{ cli: 'run --config {conf}' }")).unwrap_err();
    assert!(slot.contains("a slot no `Slot` names"), "{slot}");
    let exit = read(&one("{ cli: 'run --config {config}', exit: refused }")).unwrap_err();
    assert!(exit.contains("names no exit class"), "{exit}");
}

#[test]
fn a_command_no_journey_runs_is_named() {
    let journeys = read(&one("{ cli: 'run --config {config}' }")).expect("reads");
    let outside = leaves_outside(&journeys);
    assert_eq!(outside.len(), Leaf::ALL.len() - 1);
    assert!(outside.contains(&"state vacuum") && !outside.contains(&"run"));
}
