//! Shrink-only census of the harness's hand-written engine axis (ADR-0043 H9): cell macros, engine lists, sibling families, copied bodies and prose na ledger cells.
//! The measure lives in `dev/pytools/harness_census.py`; this runs it and holds each count under its ceiling.

use std::process::Command;

// 5 -> 1 (2026-12-13): ADR-0043 H9 PR 1 folds runner_cells!, phase_cells!, state_cells!, backend_axis! and backend_fn_cell! into cells!.
const CELL_MACRO_CEILING: u64 = 1; // ratchet-pin: harness-cell-macros (review 2027-02-01)

// 2026-12-13: #1515 derives one engine axis from ALL (200 -> 199). 2026-12-14: a `varies: none` ledger row whose cited body names two engines counts here.
// 2026-12-14: the type ledger's warehouse legs derive from ExportTarget::ALL (199 -> 198).
// 2026-12-14: #1525 removes the typed-seed ENGINES tuple (198 -> 197).
// 2026-12-16: #1565 keys known-red entries by cell, dropping one engine list (197 -> 196).
// 2026-12-17: ADR-0043 H14 step 1 puts the default schema per engine in one map, stand_seed.default_schema(), which table_name() and qualifiers() read (196 -> 197); H14 step 2 reads it from the one seed per engine.
// 2026-12-17: ADR-0043 H14 step 2 joins the stand-verify batch and cdc SQL lists into one list for the one seed (197 -> 195).
// 2026-12-17: ADR-0043 H7 PR 2, the CI stack lists are read from the stand entries, so a hand engine list goes (195 -> 194).
// 193 -> 189 (2026-12-21): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 189 -> 188 (2026-12-22): ADR-0043 H4, the `services=` port lists of the gate's rig tests are gone.
// 188 -> 187 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; the typed runner list of its live cells and the MongoDB branch of the two-run keyset row are gone, the engines of one row's gaps are a list.
// 187 -> 186 (2026-12-24): the CDC differential names the engines of its liveness probe once.
// 185 -> 183 (2026-12-25): the hand cdc-axis ledger and its sweep script are deleted; the generated cells take the engines from the product.
// 180 -> 178 (2026-12-29): MongoDB left the hand lists of the runner that is gone.
// 178 -> 176 (2026-12-31): both CDC gates read the CDC // 178 -> 173 (2026-12-28): the performance matrix takes its engines from SOURCE_ENGINES.
// 178 -> 176 (2026-12-31): both CDC gates read the CDC constructors from the rig.
// 176 -> 92 (2026-12-31): outside the gate the tools and tests take their engines from the product or the stand registry; a code location (`file.rs::fn`) and a test oracle (`duckdb_oracle`) no longer count as an engine.
// 92 -> 88 (2026-12-31): ADR-0043 H9, the two live files on a `json` override take their engines from the harness and keep one case list per engine.
// 88 -> 19 (2027-01-01): ADR-0043 H9, the release gate takes its engines from the product and what differs per engine from dev/stand/registry.yaml.
// 19 -> 1 (2027-01-01): ADR-0043 H9, no hand list of engines is left; the one is a cell over two servers whose row does not vary by engine.
const ENGINE_LIST_CEILING: u64 = 1; // ratchet-pin: harness-engine-lists (review 2027-02-01)

// 0 -> 14 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); H9 PR 3 generates the sibling families from the engine axis.
// 14 -> 13 (2026-12-21): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 13 -> 5 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
const SIBLING_FAMILY_CEILING: u64 = 5; // ratchet-pin: harness-sibling-families (review 2027-02-01)

// 0 -> 3528 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); each family folded into one parametrised body lowers it.
// 3528 -> 5352 (2026-12-14): census now counts body-renamed copies (fns clustered by normalised body, engine read from the body); was hidden.
// 5352 -> 5344 (2026-12-15): the operator-contract engine cells call one body per row; the mysql and mssql corrupt-checkpoint copies are its arms.
// 5344 -> 5227 (2026-12-15): ADR-0043 H3 PR 1, the MySQL edge cells declare their needs and no longer read as copies of the Postgres ones.
// 5227 -> 5199 (2026-12-16): the full-mode --resume cells drop a stale prose assertion and prose comments.
// 5199 -> 5195 (2026-12-18): prose comments deleted from the live cells the step-3 PR touches.
// 5195 -> 4850 (2026-12-18): the engine cells of docs/sabotage-matrix.yaml are generated, one body per scenario (ADR-0043 H11).
// 4023 -> 3766 (2026-12-22): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 3685 -> 3657 (2026-12-23): docs/operator-contract-matrix.yaml is generated from the scenario registry; its new arms share one rig builder.
// 3657 -> 3050 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; six chunked crash twins and three rapid-run twins became shared bodies.
// 3050 -> 2968 (2026-12-23): docs/cross-config-matrix.yaml is generated from the scenario registry and docs/behaviour-matrix.yaml is gone; the codec, CSV, store, reconcile, meta-column and partition tests are one body each.
// 2863 -> 2769 (2026-12-31): 19 rows of the scenario registry (key types, composite keys, non-ASCII queries, planner, split and resume) call one body through generated cells.
// 2769 -> 2757 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 2757 -> 1720 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
// 1720 -> 1696 (2027-01-01): ADR-0043 H15, the old chain tests that repeated an operator journey are gone.
// 1696 -> 1686 (2027-01-01): the cells of an undeclared fine timestamp no longer repeat the nanosecond steps.
const COPIED_LINE_CEILING: u64 = 1686; // ratchet-pin: harness-copied-lines (review 2027-02-01)

// 0 -> 1654 (2026-12-13): the census at 2e487284 (ADR-0043 H9 PR 1); the crash and resume share of the copied lines, closes with the crash bodies folded.
// 1654 -> 1946 (2026-12-13): census now counts body-renamed copies (fns clustered by normalised body, engine read from the body); was hidden.
// 1918 -> 1597 (2026-12-18): the kill and resume cells of docs/sabotage-matrix.yaml call one body per scenario.
// 1597 -> 1340 (2026-12-21): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 1340 -> 733 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; the six chunked crash twins became two shared bodies.
// 733 -> 655 (2026-12-31): 19 rows of the scenario registry (key types, composite keys, non-ASCII queries, planner, split and resume) call one body through generated cells.
// 655 -> 177 (2026-12-31): ADR-0043 H9, the MySQL, SQL Server and MongoDB copies of the resume, reconcile, crash recovery, network fault and type round-trip files are one body per scenario.
const COPIED_CRASH_LINE_CEILING: u64 = 177; // ratchet-pin: harness-copied-crash-lines (review 2027-02-01)
// 1043 -> 713 (2026-12-15): sabotage and operator-contract rows whose na reason is the same for every engine declare `varies: none`. 713 -> 707 (2026-12-15): #1503 derives the na cells of `needs:` rows from the capability seam.
// 707 -> 687 (2026-12-17): docs/cycle-matrix.yaml is generated from the product's axes; its 20 time-window na cells are cells of the one body (ADR-0043 H11 PR 2).
// 687 -> 683 (2026-12-21): docs/destination-matrix.yaml is generated from the scenario registry; its 4 prose na cells are deleted.
// 683 -> 610 (2026-12-21): docs/fail-loud-matrix.yaml is generated from the scenario registry; its 73 prose na cells are deleted (ADR-0042 D8 amendment).
// 610 -> 570 (2026-12-21): docs/pool-split-matrix.yaml is generated from the scenario registry; its 40 prose na cells are deleted.
// 570 -> 534 (2026-12-21): docs/chunking-matrix.yaml is generated from the scenario registry; its 36 prose na cells are deleted.
// 534 -> 406 (2026-12-22): docs/cdc-matrix.yaml is generated from the scenario registry; its 128 prose na cells are deleted.
// 406 -> 398 (2026-12-22): docs/cli-flag-matrix.yaml is generated from the scenario registry; its prose na cells are deleted.
// 398 -> 374 (2026-12-22): docs/url-safety-matrix.yaml is generated from the scenario registry; its 24 prose na cells are deleted.
// 374 -> 342 (2026-12-22): docs/load-mode-matrix.yaml is generated from the scenario registry; its prose na cells are deleted.
// 342 -> 300 (2026-12-23): docs/operator-contract-matrix.yaml is generated from the scenario registry; its prose na cells are deleted.
// 300 -> 288 (2026-12-23): docs/mode-transition-matrix.yaml is generated from the scenario registry; the 12 prose na cells of its four one-engine rows are now the text of those rows.
// 288 -> 276 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; the 12 prose na cells of its three one-engine rows are now the text of those rows.
// 276 -> 248 (2026-12-23): docs/sabotage-matrix.yaml is generated from the scenario registry; its prose na cells are deleted.
// 248 -> 232 (2026-12-23): docs/cross-config-matrix.yaml is generated from the scenario registry and docs/behaviour-matrix.yaml is gone; their prose na cells are deleted.
// 232 -> 224 (2026-12-24): docs/type-fidelity-matrix.yaml is generated from `CommonKind::ALL` and the scenario registry; its prose na cells are deleted.
// 13 -> 4 (2026-12-25): docs/fuzz-matrix.yaml is generated from `FuzzTarget::ALL`; its prose na cells are deleted.
const PROSE_NA_CEILING: u64 = 4; // ratchet-pin: harness-prose-na-cells (review 2027-02-01)

// 1464 -> 1238 (2026-12-15): the 226 engine cells of docs/operator-contract-matrix.yaml are generated by dev/pytools/contract_cells.py (ADR-0043 H9 item 9).
// 1238 -> 1166 (2026-12-17): the 72 engine cells of docs/cycle-matrix.yaml are generated by dev/pytools/cycle_matrix.py (ADR-0043 H11 PR 2).
// 1166 -> 1102 (2026-12-17): the 64 engine cells of tests/live/live_state_reset_partition.rs are generated from docs/mode-transition-matrix.yaml by dev/pytools/contract_cells.py (ADR-0043 H11).
// 1102 -> 943 (2026-12-17): the 159 engine cells of the 38 hand rows of docs/mode-transition-matrix.yaml (tests/live/live_mode_transition.rs) are generated from rows naming `body:` and `args:`.
// 943 -> 386 (2026-12-18): the engine cells of docs/sabotage-matrix.yaml are generated, and the rows other matrices already generate cite them (`cites:`).
// 386 -> 347 (2026-12-21): the hand test cells of docs/fail-loud-matrix.yaml are scenario rows of the registry (ADR-0042 D8 amendment).
// 347 -> 306 (2026-12-21): the hand test cells of docs/chunking-matrix.yaml are scenario rows of the registry (ADR-0042 D8 amendment).
// 306 -> 293 (2026-12-21): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 293 -> 258 (2026-12-22): docs/cdc-matrix.yaml is generated from the scenario registry; the census counts only rows naming two or more tests, so rows split into one row per test took their tests out of the count, and no test was deleted.
// 258 -> 250 (2026-12-22): docs/cli-flag-matrix.yaml is generated from the scenario registry; two time-window tests are generated cells now, and the other six left the count because the census counts only rows naming two or more tests; no other test was deleted.
// 250 -> 249 (2026-12-22): docs/url-safety-matrix.yaml is generated from the scenario registry; the census counts only rows naming two or more tests, and no test was deleted.
// 249 -> 246 (2026-12-23): the stale-estimate cells are generated (-4); the MongoDB log-gone cell of the CDC row is a hand test again (+1).
// 246 -> 236 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; the parallel keyset and rapid-run cells and a MongoDB arm are generated; two Oracle sweeps are rows that run once, which the census does not count, and no test was deleted.
// 236 -> 181 (2026-12-23): docs/cross-config-matrix.yaml is generated from the scenario registry and docs/behaviour-matrix.yaml is gone; the per-engine tests are generated cells, and rows that run once left the count because the census counts only rows naming two or more tests.
// 181 -> 161 (2026-12-24): docs/type-fidelity-matrix.yaml is generated; its cells per kind and engine call one body, its hand tests are rows that run once and leave the count because the census counts only rows naming two or more tests, and no test was deleted.
// 149 -> 142 (2026-12-25): docs/source-conformance-matrix.yaml is generated from `SourceMethod::ALL`.
// 142 -> 140 (2026-12-25): the cut-connection row of docs/resilience-matrix.yaml calls one body on every engine.
// 140 -> 74 (2026-12-31): 19 rows of the scenario registry (key types, composite keys, non-ASCII queries, planner, split and resume) call one body through generated cells.
// 74 -> 0 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
const HAND_CELL_CEILING: u64 = 0; // ratchet-pin: harness-hand-cells (review 2027-02-01)

// 0 -> 2111 (2026-12-17): hand fns named `_<engine>` outside `@generated` regions, 2022 of them under tests/ (design rule 20, owner chat 2026-12-17); a family folded into a cells! body lowers it.
// 2111 -> 1888 (2026-12-17): the 64 generated cells of live_state_reset_partition.rs and the 159 of live_mode_transition.rs are `@generated` regions.
// 2111 -> 2110 (2026-12-17): ADR-0043 H14 step 2, the deleted seed_mssql fn of dev/pytools/legacy_stand.py.
// 2110 -> 2109 (2026-12-18): ADR-0043 H14 step 2, the deleted seed_mongo fn of dev/pytools/legacy_stand.py.
// 1888 -> 1349 (2026-12-18): the generated cells of docs/sabotage-matrix.yaml are `@generated` regions.
// 1349 -> 1347 (2026-12-19): merge of main into the H14 step 2 branch; the merged tree measures 1347.
// 1347 -> 1334 (2026-12-21): the per-engine hand tests of nine chunking rows call one body through generated cells.
// 1334 -> 1332 (2026-12-22): the time-window cells call one body through generated cells.
// 1332 -> 1322 (2026-12-22): the preflight probes live in the engine modules.
// 1322 -> 1318 (2026-12-23): docs/resilience-matrix.yaml is generated from the scenario registry and the product's phases and runners; three parallel keyset tests and one Oracle rapid-run test are generated cells now.
// 1318 -> 1276 (2026-12-23): docs/cross-config-matrix.yaml is generated from the scenario registry and docs/behaviour-matrix.yaml is gone; the per-engine hand tests of its rows call one body through generated cells.
// 1276 -> 1275 (2026-12-24): the PostgreSQL baseline text-check test went with the check.
// 1275 -> 1270 (2026-12-25): the source conformance cells call one body through generated cells.
// 1270 -> 1269 (2026-12-25): the CDC sweep script is deleted.
// 1269 -> 1268 (2026-12-27): the MySQL cell tests moved into the MySQL crate.
// 1268 -> 1192 (2026-12-31): 19 rows of the scenario registry (key types, composite keys, non-ASCII queries, planner, split and resume) call one body through generated cells.
// 1192 -> 1184 (2026-12-31): 15 CDC rows of the scenario registry and the parallel keyset row call one body through generated cells.
// 1184 -> 1183 (2027-01-01): dev/cdc-oracle asks a class per engine.
// 1179 -> 1178 (2027-01-01): the cells of an undeclared fine timestamp carry no engine in their names.
// 1178 -> 1177 (2027-01-01): the MCP tools are asked by one body over the engines.
// 1177 -> 1176 (2027-01-02): one body grades a skipping chunk column on four engines.
const ENGINE_NAMED_FN_CEILING: u64 = 1176; // ratchet-pin: harness-engine-named-fns (review 2027-02-01)

/// Run the census tool with `args`, returning its stdout.
fn census(args: &[&str]) -> String {
    let out = Command::new("python3")
        .arg("dev/pytools/harness_census.py")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    assert!(
        out.status.success(),
        "harness_census {args:?} failed:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn the_census_grades_its_own_fixture() {
    assert_eq!(census(&["--self-test"]), "harness_census self-test: ok");
}

#[test]
fn the_hand_written_engine_axis_only_shrinks() {
    let counts: serde_json::Value =
        serde_json::from_str(&census(&[])).expect("the census prints one JSON object");
    for key in ["axis_generic_fns", "phase_na_cells"] {
        assert_eq!(
            counts[key].as_u64(),
            Some(0),
            "{key} must be 0: derive the cells from the product axis (dev/pytools/harness_census.py --detail lists them)"
        );
    }
    let pins = [
        ("cell_macros", CELL_MACRO_CEILING),
        ("engine_lists", ENGINE_LIST_CEILING),
        ("sibling_families", SIBLING_FAMILY_CEILING),
        ("copied_lines", COPIED_LINE_CEILING),
        ("copied_crash_lines", COPIED_CRASH_LINE_CEILING),
        ("prose_na_cells", PROSE_NA_CEILING),
        ("hand_cells", HAND_CELL_CEILING),
        ("engine_named_fns", ENGINE_NAMED_FN_CEILING),
    ];
    for (key, ceiling) in pins {
        let measured = counts[key]
            .as_u64()
            .unwrap_or_else(|| panic!("the census prints no number for {key}: {counts}"));
        assert!(
            measured <= ceiling,
            "{key} is {measured}, ceiling {ceiling}: fold the new copy into the generator (dev/pytools/harness_census.py --detail lists them)"
        );
        assert!(
            measured >= ceiling,
            "{key} is {measured}, below its ceiling {ceiling}: lower the pin in tests/offline/harness_census_ratchet.rs to {measured}"
        );
    }
}
