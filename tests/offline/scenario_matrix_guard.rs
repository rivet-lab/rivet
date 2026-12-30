//! Every scenario-sourced matrix in `docs/` and its wrapper cells are the generator's output over the registry of tests/scenarios (ADR-0042 D8 amendment of 2026-12-21).

use crate::chunking_matrix_guard::{all_fn_names, test_fns_of};
use rivet::cli_for_tests::Leaf;
use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::capability_cells::cell;
use rivet::config::load::{LoadTargetKind, PartitionForm};
use rivet::config::{DestinationType, SourceType};
use rivet::error::{Code, ErrorKind, codes};
use rivet::pipeline::BatchRunner;
use rivet::pipeline::for_tests::{ModeClass, VerdictKind};
use rivet::types::kind::CommonKind;
use rivet::types::target::ExportTarget;
use rivet_scenarios::artifact::{ArtifactClass, HEADER, SCENARIOS};
use rivet_scenarios::attr::{
    Axis, Body, Column, Decl, External, ExternalPerSource, Matrix, Ran, Scenario,
    codes_without_a_row, matrix_columns,
};
use rivet_scenarios::cdc_axis::{self, CdcDrill, CdcField, CdcHook, CdcPromise, GradedBy};
use rivet_scenarios::cdc_flag::{self, CdcFlag};
use rivet_scenarios::config_field;
use rivet_scenarios::csv::CsvPromise;
use rivet_scenarios::fuzz::{FuzzTarget, UNFUZZED};
use rivet_scenarios::leftover::column_runner;
use rivet_scenarios::partition::{self, PartitionBy};
use rivet_scenarios::runner::{Graded, RUNNER_ROWS, Reach, Runner, RunnerMatrix, RunnerRow, Seam};
use rivet_scenarios::sabotage::{self, Beside, Lost, StateTable};
use rivet_scenarios::source_method::{self, SourceMethod};
use rivet_scenarios::transition::{self, Switch};
use rivet_scenarios::{UnitPhase, crash, guarantees, kind};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::{LazyLock, Mutex};

/// The variable that makes `the_scenario_matrices_are_the_generators_output` rewrite the files.
const WRITE_ENV: &str = "RIVET_SCENARIO_MATRIX_WRITE";

/// The registry the generator reads: every matrix with its columns and every row with the cells its body makes.
fn registry() -> serde_json::Value {
    let matrices: Vec<serde_json::Value> = Matrix::ALL
        .iter()
        .map(|matrix| {
            let (axis, columns) = matrix_columns(*matrix);
            let scenarios: Vec<serde_json::Value> = Scenario::ALL
                .iter()
                .filter(|s| s.decl().listed_in(*matrix))
                .map(|s| {
                    let d = s.decl();
                    let cells: Vec<serde_json::Value> = d
                        .cells()
                        .iter()
                        .map(|c| {
                            let wrapper = c.wrapped.then(|| {
                                let spelling = c.column.map(Column::spelling);
                                serde_json::json!({
                                    "scenario": format!("{s:?}"),
                                    "variant": c.column.map(Column::kind),
                                    "enum": spelling.as_ref().map(|(e, _)| *e),
                                    "column": spelling.map(|(_, v)| v),
                                })
                            });
                            let live = d.live().zip(c.column.map(Column::spelling)).map(|(live, (_, variant))| {
                                serde_json::json!({ "file": live.file, "body": live.body, "variant": variant })
                            });
                            let stand = c.column.and_then(|column| d.stand_of(column));
                            serde_json::json!({ "column": c.column.map(Column::label), "test": c.test, "wrapper": wrapper, "live": live, "stand": stand })
                        })
                        .collect();
                    let gaps: Vec<serde_json::Value> = d
                        .open_columns()
                        .iter()
                        .map(|(c, why)| serde_json::json!({ "column": c.label(), "why": why }))
                        .collect();
                    let ids: Vec<&str> = d.codes.iter().map(|c| c.id).collect();
                    let (id, kind) = id_and_kind(*matrix, &d);
                    serde_json::json!({ "id": id, "kind": kind, "what": d.what, "axis": d.body.axis().kind(), "codes": ids, "needs": need_ids(d.needs), "gap": d.open().filter(|_| d.body.axis() == Axis::Once), "gaps": gaps, "oracle": d.oracle, "cells": cells })
                })
                .collect();
            let rows = [derived(*matrix), scenarios].concat();
            let labels: Vec<&str> = columns.iter().map(|c| c.label()).collect();
            serde_json::json!({ "slug": matrix.slug(), "header": matrix.header(), "axis": axis, "columns": labels, "crashes": crashes(*matrix), "rows": rows })
        })
        .collect();
    serde_json::json!({ "matrices": matrices, "artifacts": artifacts(), "runners": runners() })
}

/// Every derived row of `matrix`: the common kinds, the partition forms, the source methods, the fuzz targets the `rivet cdc` flags, the stream axes or the config fields it lists.
fn derived(matrix: Matrix) -> Vec<serde_json::Value> {
    [
        kinds(matrix),
        partitions(matrix),
        methods(matrix),
        switches(matrix),
        resumes(matrix),
        lost_tables(matrix),
        commands_beside(matrix),
        fuzzed(matrix),
        cdc_flags(matrix),
        cdc_axes(matrix),
        config_fields(matrix),
    ]
    .concat()
}

/// The config schema as `rivet schema config` prints it.
static SCHEMA: LazyLock<serde_json::Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../schemas/rivet.schema.json")).expect("the schema")
});

/// A leaf property of the config schema: the path an operator writes it at, and the schema's words for it.
struct ConfigLeaf {
    path: String,
    words: String,
}

/// The struct a property's value is, through a reference, an option or a list; `None` for a leaf and for a map, whose keys the operator names.
fn block_of(value: &serde_json::Value) -> Option<&'static str> {
    let named = value["$ref"]
        .as_str()
        .and_then(|r| r.strip_prefix("#/$defs/"));
    if let Some((name, def)) = named.and_then(|n| SCHEMA["$defs"].as_object()?.get_key_value(n)) {
        let holds = def["properties"].is_object();
        return if holds { Some(name) } else { block_of(def) };
    }
    let any = ["anyOf", "oneOf"].into_iter();
    let any = any.filter_map(|k| value[k].as_array()).flatten();
    any.chain(value.get("items")).find_map(block_of)
}

/// Every leaf property of the config schema, by struct and name, each at its shortest path.
fn schema_leaves() -> BTreeMap<String, ConfigLeaf> {
    let mut leaves = BTreeMap::new();
    let mut open = VecDeque::from([("Config", String::new())]);
    let mut seen = BTreeSet::from(["Config"]);
    while let Some((name, at)) = open.pop_front() {
        let def = if name == "Config" {
            &*SCHEMA
        } else {
            &SCHEMA["$defs"][name]
        };
        for (key, value) in def["properties"].as_object().expect("a struct") {
            let path = format!("{at}{key}");
            let list = value["type"].as_str() == Some("array");
            if let Some(block) = block_of(value) {
                if seen.insert(block) {
                    let dot = if list { "[]." } else { "." };
                    open.push_back((block, format!("{path}{dot}")));
                }
                continue;
            }
            let words = value["description"].as_str().unwrap_or_default();
            let words = words.split("\n\n").next().unwrap_or_default();
            let words = words.split_whitespace().collect::<Vec<_>>().join(" ");
            leaves.insert(format!("{name}.{key}"), ConfigLeaf { path, words });
        }
    }
    leaves
}

/// The rows of the cross-config matrix: one per leaf property of the config schema, held by the test that fails without the field; none for another matrix.
fn config_fields(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::CrossConfig {
        return Vec::new();
    }
    let leaves = schema_leaves();
    let row = |&(id, test): &config_field::Held| {
        let leaf = leaves.get(id)?;
        let what = if leaf.words.is_empty() {
            format!("`{}`", leaf.path)
        } else {
            format!("`{}`: {}", leaf.path, leaf.words)
        };
        let cell =
            serde_json::json!({ "column": null, "test": test, "wrapper": null, "live": null });
        Some(
            serde_json::json!({ "id": id, "what": what, "axis": Axis::Once.kind(), "cells": [cell] }),
        )
    };
    config_field::FIELDS.iter().filter_map(row).collect()
}

/// The config fields with a row are the leaf properties of the schema `rivet schema config` prints, no more and no fewer.
#[test]
fn every_leaf_field_of_the_config_schema_has_a_cross_config_row() {
    let leaves: BTreeSet<String> = schema_leaves().into_keys().collect();
    let held = config_field::FIELDS.iter().map(|(id, _)| id.to_string());
    let listed: Vec<String> = held.collect();
    let held: BTreeSet<String> = listed.iter().cloned().collect();
    assert_eq!(held.len(), listed.len(), "a field is listed twice");
    let missing: Vec<_> = leaves.difference(&held).collect();
    let gone: Vec<_> = held.difference(&leaves).collect();
    assert!(
        missing.is_empty() && gone.is_empty(),
        "tests/scenarios/src/config_field.rs: name the test that fails without each of {missing:?}; \
         no longer in the schema: {gone:?}"
    );
}

/// The flag rows of the cdc-cli-surface matrix, each with a generated live cell per engine that reads the flag; none for another matrix.
fn cdc_flags(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::CdcCliSurface {
        return Vec::new();
    }
    let row = |&f: &CdcFlag| {
        let cell = |e: SourceType| {
            let command = f.command(e);
            let live = serde_json::json!({ "file": cdc_flag::FILE, "body": cdc_flag::BODY, "variant": format!("{e:?}"), "kind": format!("CdcCommand::{command:?}") });
            serde_json::json!({ "column": e.label(), "test": command.test(e), "wrapper": null, "live": live })
        };
        let engines = f.engines();
        let only = (engines.len() < SourceType::ALL.len()).then(|| engines[0].label());
        let cells: Vec<_> = engines.into_iter().map(cell).collect();
        serde_json::json!({ "id": f.name(), "what": f.what(), "axis": Axis::Source.kind(), "only": only, "cells": cells })
    };
    CdcFlag::ALL.iter().map(row).collect()
}

/// The rows of the cdc-axis matrix: a field, a crash point or a promise each, then the ones held elsewhere or open; none for another matrix.
fn cdc_axes(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::CdcAxis {
        return Vec::new();
    }
    let live = |e: SourceType, test: String, body: &str, kind: String| {
        let live = serde_json::json!({ "file": cdc_axis::FILE, "body": body, "variant": format!("{e:?}"), "kind": kind });
        serde_json::json!({ "column": e.label(), "test": test, "wrapper": null, "live": live })
    };
    let drilled =
        |e: SourceType, d: CdcDrill| live(e, d.test(e), CdcDrill::BODY, format!("CdcDrill::{d:?}"));
    let crashed =
        |e: SourceType, h: CdcHook| live(e, h.test(e), CdcHook::BODY, format!("CdcHook::{h:?}"));
    let row = |id: &str, what: &str, only: Option<&str>, cells: Vec<serde_json::Value>| serde_json::json!({ "id": id, "what": what, "axis": Axis::Source.kind(), "only": only, "cells": cells });
    let fields = CdcField::ALL.iter().map(|f| {
        let engines = f.engines();
        let only = (engines.len() < SourceType::ALL.len()).then(|| engines[0].label());
        let cells = engines.iter().map(|e| drilled(*e, f.drill())).collect();
        row(f.id(), f.what(), only, cells)
    });
    let hooks = CdcHook::ALL.iter().map(|h| {
        let cells = SourceType::ALL.iter().map(|e| crashed(*e, *h)).collect();
        row(h.id(), h.what(), None, cells)
    });
    let promises = CdcPromise::ALL.iter().map(|p| {
        let cell = |e: &SourceType| match p.graded_by() {
            GradedBy::Drill(d) => drilled(*e, d),
            GradedBy::Crash(h) => crashed(*e, h),
        };
        row(
            p.id(),
            p.what(),
            None,
            SourceType::ALL.iter().map(cell).collect(),
        )
    });
    let elsewhere = cdc_axis::ELSEWHERE.iter().map(|r| {
        let cells: Vec<_> = r.held.iter().map(|test| serde_json::json!({ "column": null, "test": test, "wrapper": null, "live": null })).collect();
        serde_json::json!({ "id": r.id, "what": r.what, "axis": Axis::Once.kind(), "gap": r.held.err(), "cells": cells })
    });
    fields
        .chain(hooks)
        .chain(promises)
        .chain(elsewhere)
        .collect()
}

/// The field rows are the fields of the `cdc:` block in the config's JSON schema, and the crash rows the `cdc_` points the product can be crashed at.
#[test]
fn the_cdc_axis_rows_are_the_fields_and_the_crash_points_of_a_stream() {
    let schema = std::fs::read_to_string("schemas/rivet.schema.json").expect("the config schema");
    let schema: serde_json::Value = serde_json::from_str(&schema).expect("the schema is JSON");
    let block = schema["$defs"]["CdcExportConfig"]["properties"].as_object();
    let fields: BTreeSet<&str> = block
        .expect("the `cdc:` block")
        .keys()
        .map(String::as_str)
        .collect();
    let rows: BTreeSet<&str> = CdcField::ALL.iter().map(|f| f.id()).collect();
    assert_eq!(rows, fields);
    let surface = crate::harness_env_hygiene_guard::product_env_surface();
    let points: BTreeSet<&str> = surface
        .keys()
        .filter_map(|site| {
            site.split_once("maybe_panic_at \"cdc_")
                .map(|(_, p)| p.trim_end_matches('"'))
        })
        .collect();
    let rows: BTreeSet<&str> = CdcHook::ALL
        .iter()
        .map(|h| h.id().trim_start_matches("cdc_"))
        .collect();
    assert_eq!(rows, points);
}

/// The flag rows and the flags clap gives `rivet cdc` are one set, named once each.
#[test]
fn the_cdc_flag_rows_are_the_flags_of_the_command() {
    let rows: BTreeSet<String> = CdcFlag::ALL.iter().map(|f| f.name().into()).collect();
    assert_eq!(rows, crate::cli_reference::subcommand_flags("cdc"));
    assert_eq!(rows.len(), CdcFlag::ALL.len(), "a flag is named twice");
}

/// The rows of the fuzz matrix, a target each and then a gap per parser with none; none for another matrix.
fn fuzzed(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::Fuzz {
        return Vec::new();
    }
    let targets = FuzzTarget::ALL.iter().map(|t| {
        let cell = serde_json::json!({ "column": null, "test": t.name(), "wrapper": null, "live": null });
        serde_json::json!({ "id": t.row_id(), "what": t.what(), "axis": Axis::Once.kind(), "cells": [cell] })
    });
    let open = UNFUZZED.iter().map(|u| serde_json::json!({ "id": u.id, "what": u.what, "axis": Axis::Once.kind(), "gap": u.why, "cells": [] }));
    targets.chain(open).collect()
}

/// The method rows of the source-conformance matrix, each with a generated live cell per engine; none for another matrix.
fn methods(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::SourceConformance {
        return Vec::new();
    }
    let row = |&m: &SourceMethod| {
        let cell = |e: SourceType| {
            let live = serde_json::json!({ "file": source_method::FILE, "body": source_method::BODY, "variant": format!("{e:?}"), "kind": format!("SourceMethod::{m:?}") });
            serde_json::json!({ "column": e.label(), "test": source_method::test(m, e), "wrapper": null, "live": live })
        };
        let cells: Vec<_> = SourceType::ALL.iter().copied().map(cell).collect();
        serde_json::json!({ "id": m.row_id(), "what": m.what(), "axis": Axis::Source.kind(), "cells": cells })
    };
    SourceMethod::ALL.iter().map(row).collect()
}

/// The row `id`, with a generated live cell of `body` (its file, then its name) on each of `engines`.
fn live_row(
    (id, what): (&str, &str),
    (file, body): (&str, &str),
    kind: &str,
    engines: &[SourceType],
    needs: &[Capability],
) -> serde_json::Value {
    let cell = |e: &SourceType| {
        let live = serde_json::json!({ "file": file, "body": body, "variant": format!("{e:?}"), "kind": kind });
        serde_json::json!({ "column": e.label(), "test": format!("{id}_{}", e.label()), "wrapper": null, "live": live })
    };
    let needs = need_ids(needs);
    let only = (needs.is_empty() && engines.len() == 1).then(|| engines[0].label());
    let cells: Vec<_> = engines.iter().map(cell).collect();
    serde_json::json!({ "id": id, "what": what, "axis": Axis::Source.kind(), "needs": needs, "only": only, "cells": cells })
}

/// The rows of the pairs of mode classes no scenario row walks; none for another matrix.
fn switches(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::ModeTransition {
        return Vec::new();
    }
    let row = |s: Switch| {
        let kind = format!("Switch::between(Class::{:?}, Class::{:?})", s.from, s.to);
        let engines = s.engines();
        live_row(
            (&s.row_id(), &s.what()),
            (transition::FILE, transition::SWITCH_BODY),
            &kind,
            &engines,
            s.needs(),
        )
    };
    let own = Switch::all().into_iter().filter(|s| s.held_by().is_none());
    own.map(row).collect()
}

/// The rows of the states of a prefix a `--resume` finds; none for another matrix.
fn resumes(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::ModeTransition {
        return Vec::new();
    }
    let row = |v: VerdictKind| {
        let kind = format!("VerdictKind::{v:?}");
        let row = transition::verdict_row(v);
        live_row(
            row,
            (transition::FILE, transition::RESUME_BODY),
            &kind,
            &SourceType::ALL,
            &[],
        )
    };
    VerdictKind::ALL.into_iter().map(row).collect()
}

/// The rows of the state tables whose rows are lost, each at the stage that fills it; none for another matrix.
fn lost_tables(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::Sabotage {
        return Vec::new();
    }
    let row = |t: StateTable| {
        let Some(Lost::After(stage)) = t.lost() else {
            return None;
        };
        let kind = format!("StateTable::named({:?})", t.name());
        let (id, what) = t.row(stage);
        let body = (sabotage::FILE, sabotage::LOST_BODY);
        Some(live_row(
            (&id, &what),
            body,
            &kind,
            &stage.engines(),
            stage.needs(),
        ))
    };
    StateTable::all().filter_map(row).collect()
}

/// The rows of the commands that meet a live run and have no scenario row; none for another matrix.
fn commands_beside(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::Sabotage {
        return Vec::new();
    }
    let row = |leaf: &Leaf| {
        let kind = format!("Leaf::{leaf:?}");
        let (id, what) = sabotage::beside_row(*leaf);
        let body = (sabotage::FILE, sabotage::BESIDE_BODY);
        live_row((&id, &what), body, &kind, &SourceType::ALL, &[])
    };
    let derived = |leaf: &&Leaf| sabotage::beside(**leaf) == Beside::Derived;
    Leaf::ALL.iter().filter(derived).map(row).collect()
}

/// Every state table, every command and every batch runner is graded by a derived row, by a scenario row of the sabotage matrix, or by the reason it needs none.
#[test]
fn every_state_table_command_and_runner_has_its_sabotage_row() {
    let listed = |s: Scenario| assert!(s.decl().listed_in(Matrix::Sabotage), "{s:?}");
    for table in StateTable::all() {
        match table.lost() {
            Some(Lost::Row(row)) => listed(row),
            Some(Lost::After(_) | Lost::NoRows(_)) => {}
            None => panic!("{table:?}: say in StateTable::lost what a run does without its rows"),
        }
    }
    for leaf in Leaf::ALL {
        match sabotage::beside(*leaf) {
            Beside::Row(row) => listed(row),
            Beside::Static => assert_eq!(leaf.role().name(), "meta", "{leaf:?}"),
            Beside::Derived => {}
        }
    }
    for runner in BatchRunner::ALL {
        match sabotage::killed_by(*runner) {
            Some(row) => listed(row),
            None => assert!(runner.has_crash_cells(), "{runner:?} is killed by no cell"),
        }
    }
}

/// Every ordered pair of two classes a config can name is a derived row or a scenario row of the mode-transition matrix.
#[test]
fn every_pair_of_mode_classes_has_a_mode_transition_row() {
    let named = ModeClass::ALL.len() - 1;
    assert_eq!(Switch::all().len(), named * (named - 1));
    for s in Switch::all() {
        if let Some(row) = s.held_by() {
            assert!(
                row.decl().listed_in(Matrix::ModeTransition),
                "{s:?}: {row:?}"
            );
        }
    }
}

/// The derived partition rows of the load-spec matrix, each with a cell per warehouse; none for another matrix.
fn partitions(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::LoadSpec {
        return Vec::new();
    }
    let cells = LoadTargetKind::ALL.map(|t| serde_json::json!({ "column": t.label(), "test": partition::TEST, "wrapper": null, "live": null }));
    PartitionBy::ALL
        .into_iter()
        .flat_map(PartitionBy::rows)
        .map(|(id, what)| serde_json::json!({ "id": id, "what": what, "axis": Axis::LoadTarget.kind(), "cells": cells }))
        .collect()
}

/// The partition rows name every form the product's `partition:` block has, and their test is in its file.
#[test]
fn the_partition_rows_name_every_form_of_the_product() {
    let named = PartitionBy::ALL.map(|by| format!("{by:?}"));
    assert_eq!(named, PartitionForm::VARIANT_NAMES);
    assert!(holds_test(partition::FILE, partition::TEST));
}

/// What a row of a kind promises and its cells.
type KindCells = fn(CommonKind) -> (String, Vec<serde_json::Value>);

/// The matrices with a row per common kind, each with what makes its cells.
const KIND_MATRICES: &[(Matrix, KindCells)] = &[
    (Matrix::TypeFidelity, fidelity_cells),
    (Matrix::CdcTypeFidelity, cdc_cells),
    (Matrix::WarehouseLoad, warehouse_cells),
    (Matrix::CsvFidelity, csv_cells),
];

/// The derived kind rows of the type matrices as the generator reads them; none for another matrix.
fn kinds(matrix: Matrix) -> Vec<serde_json::Value> {
    let derived = KIND_MATRICES.iter().find(|(m, _)| *m == matrix);
    let Some((_, cells)) = derived else {
        return Vec::new();
    };
    CommonKind::ALL
        .into_iter()
        .map(|k| {
            let (what, cells) = cells(k);
            serde_json::json!({ "id": kind::row_id(k), "what": what, "axis": Axis::Source.kind(), "reads": k.label(), "oracle": "independent", "cells": cells })
        })
        .collect()
}

/// What a source column of `k` must keep, and a generated live cell per engine that has one.
fn fidelity_cells(k: CommonKind) -> (String, Vec<serde_json::Value>) {
    let cell = |e: SourceType| {
        let live = serde_json::json!({ "file": kind::FILE, "body": kind::BODY, "variant": format!("{e:?}"), "kind": format!("CommonKind::{k:?}") });
        serde_json::json!({ "column": e.label(), "test": kind::test(k, e), "wrapper": null, "live": live })
    };
    let cells = kind::engines(k).into_iter().map(cell).collect();
    (kind::what(k).to_string(), cells)
}

/// What the change stream must deliver of a column of `k`, and the parity test of each engine whose stream captures one.
fn cdc_cells(k: CommonKind) -> (String, Vec<serde_json::Value>) {
    let cell = |e: SourceType| serde_json::json!({ "column": e.label(), "test": kind::cdc_test(e), "wrapper": null, "live": null });
    let cells = kind::cdc_engines(k).into_iter().map(cell).collect();
    (kind::what_a_stream_delivers(k), cells)
}

/// What a CSV part must hold of a value of `k`, and the test of each promise that writes one.
fn csv_cells(k: CommonKind) -> (String, Vec<serde_json::Value>) {
    let cell = |p: CsvPromise| serde_json::json!({ "column": p.label(), "test": p.kinds_test(), "wrapper": null, "live": null });
    (
        kind::what_a_csv_cell_holds(k),
        CsvPromise::ALL.into_iter().map(cell).collect(),
    )
}

/// What a warehouse must read of a column of `k`, and the load test of each warehouse that holds one.
fn warehouse_cells(k: CommonKind) -> (String, Vec<serde_json::Value>) {
    let cell = |t: ExportTarget| serde_json::json!({ "column": t.label(), "test": kind::load_test(t), "wrapper": null, "live": null });
    let cells = kind::targets(k).into_iter().map(cell).collect();
    (kind::what_a_target_reads(k), cells)
}

/// The derived crash rows of the resilience matrix as the generator reads them; none for another matrix.
fn crashes(matrix: Matrix) -> Vec<serde_json::Value> {
    if matrix != Matrix::Resilience {
        return Vec::new();
    }
    UnitPhase::ALL
        .iter()
        .map(|&phase| {
            let (columns, runners): (Vec<_>, Vec<_>) = crash::cells(phase)
                .into_iter()
                .partition(|&(kind, runner)| runner == column_runner(kind));
            let names = |cells: Vec<(SourceType, _)>| -> Vec<String> {
                cells.into_iter().map(|(k, r)| crash::cell_name(k, r)).collect()
            };
            let holds: Vec<String> = guarantees(phase).iter().map(|g| format!("{g:?}")).collect();
            serde_json::json!({ "id": crash::row_id(phase), "what": crash::what(phase), "holds": holds, "guarantee": format!("{:?}", crash::headline(phase)), "columns": names(columns), "runners": names(runners) })
        })
        .collect()
}

/// The scenario-artifact matrix as the generator reads it: the classes and every scenario with the engines it is refused on, whether it streams, and its expectations.
fn artifacts() -> serde_json::Value {
    let classes: Vec<serde_json::Value> = ArtifactClass::ALL
        .iter()
        .map(|c| serde_json::json!({ "id": c.id(), "what": c.what() }))
        .collect();
    let rows: Vec<serde_json::Value> = SCENARIOS
        .iter()
        .map(|s| {
            let refused: Vec<(&str, String)> = SourceType::ALL
                .iter()
                .filter_map(|&e| s.refused(e).map(|n| (e.label(), cell(e, n).capability)))
                .collect();
            let expect: Vec<(&str, String)> = s.expect.iter().map(|(c, n)| (c.id(), n.spelling())).collect();
            serde_json::json!({ "id": s.id, "what": s.what, "refused": refused, "streams": s.streams(), "expect": expect })
        })
        .collect();
    let engines: Vec<&str> = SourceType::ALL.iter().map(|e| e.label()).collect();
    serde_json::json!({ "header": HEADER, "engines": engines, "classes": classes, "rows": rows })
}

/// The runner matrices as the generator reads them: their columns and rows, each with the cells of the runners it grades itself.
fn runners() -> Vec<serde_json::Value> {
    let columns: Vec<&str> = Runner::all().into_iter().map(Runner::label).collect();
    let cell = |row: &RunnerRow, runner: Runner| {
        let (kind, name) = match row.graded(runner)? {
            Graded::Test(name) => ("test", name.to_string()),
            Graded::Holds(guarantee) => ("guarantee", format!("{guarantee:?}")),
        };
        Some(serde_json::json!({ "column": runner.label(), "kind": kind, "name": name }))
    };
    let row = |r: &RunnerRow| {
        let cells: Vec<_> = Runner::all()
            .into_iter()
            .filter_map(|on| cell(r, on))
            .collect();
        serde_json::json!({ "id": r.id, "what": r.what, "reach": r.reach.label(), "seam": r.seam.map(Seam::label), "cells": cells })
    };
    RunnerMatrix::ALL
        .into_iter()
        .map(|m| {
            let rows: Vec<_> = RUNNER_ROWS.iter().filter(|r| r.matrix == m).map(row).collect();
            serde_json::json!({ "slug": m.slug(), "header": m.header(), "columns": columns, "rows": rows })
        })
        .collect()
}

/// Every runner a row is about has a cell or passes through the row's seam, and no other runner has one.
#[test]
fn every_runner_row_answers_for_every_runner() {
    let faults: Vec<String> = RUNNER_ROWS
        .iter()
        .flat_map(|r| r.faults(&Runner::all()))
        .collect();
    assert_eq!(faults, Vec::<String>::new());
    let ids: BTreeSet<&str> = RUNNER_ROWS.iter().map(|r| r.id).collect();
    assert_eq!(ids.len(), RUNNER_ROWS.len(), "a row id is named twice");
}

/// A row over the change stream and the single runner.
fn runner_row(
    reach: Reach,
    seam: Option<Seam>,
    cells: &'static [(&'static [Runner], Graded)],
) -> RunnerRow {
    RunnerRow {
        matrix: RunnerMatrix::Coverage,
        id: "fixture",
        what: "a fixture",
        reach,
        seam,
        cells,
    }
}

#[test]
fn a_runner_row_names_each_hole_it_has() {
    const ON_CDC: &[(&[Runner], Graded)] = &[(&[Runner::Cdc], Graded::Test("t"))];
    const TWICE: &[(&[Runner], Graded)] = &[
        (&[Runner::Cdc], Graded::Test("t")),
        (&[Runner::Cdc], Graded::Test("u")),
    ];
    let single = Runner::all()[0];
    let runners = [single, Runner::Cdc];
    for (row, want) in [
        (runner_row(Reach::Stream, None, ON_CDC), vec![]),
        (
            runner_row(Reach::Every, Some(Seam::JobWrapper), ON_CDC),
            vec![],
        ),
        (
            runner_row(Reach::Every, None, ON_CDC),
            vec!["fixture: single has no cell and no seam"],
        ),
        (
            runner_row(Reach::Every, Some(Seam::ChunkPreamble), ON_CDC),
            vec![
                "fixture: single has no cell and no seam",
                "fixture: no cell, or a seam no runner needs",
            ],
        ),
        (
            runner_row(Reach::Stream, Some(Seam::JobWrapper), ON_CDC),
            vec!["fixture: no cell, or a seam no runner needs"],
        ),
        (
            runner_row(Reach::WholeQuery, None, &[]),
            vec![
                "fixture: single has no cell and no seam",
                "fixture: no cell, or a seam no runner needs",
            ],
        ),
        (
            runner_row(Reach::Stream, None, TWICE),
            vec!["fixture: cdc is graded twice"],
        ),
    ] {
        assert_eq!(row.faults(&runners), want);
    }
    let outside = runner_row(Reach::Batch, None, ON_CDC).faults(&[Runner::Cdc]);
    assert_eq!(outside, ["fixture: cdc is outside its reach"]);
}

/// A row's id in `matrix` and its kind there: the flag matrix keys a row that grades a flag by the flag.
fn id_and_kind(matrix: Matrix, d: &Decl) -> (&'static str, Option<&'static str>) {
    match (matrix == Matrix::CliFlag, d.flag) {
        (true, Some(flag)) => (flag, Some("flag")),
        (true, None) => (d.id, Some("behaviour")),
        (false, _) => (d.id, None),
    }
}

/// The `needs:` spelling of each capability a row needs, as the seam's cells spell it.
fn need_ids(needs: &[Capability]) -> Vec<String> {
    needs
        .iter()
        .filter_map(|&need| {
            SourceType::ALL
                .iter()
                .map(|&s| cell(s, need).capability)
                .next()
        })
        .collect()
}

/// Run the generator with `args` and `input` on stdin: its exit success and its stdout and stderr.
fn generator(args: &[&str], input: &str) -> (bool, String) {
    let mut child = Command::new("python3")
        .args(["-m", "dev.pytools.scenario_matrix"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 is a prerequisite of every gate script in this repo");
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(input.as_bytes())
        .expect("write the registry");
    let out = child.wait_with_output().expect("the generator exits");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn the_scenario_generator_grades_its_own_fixture() {
    let (ok, text) = generator(&["--self-test"], "");
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "scenario_matrix self-test: ok");
}

#[test]
fn the_scenario_matrices_are_the_generators_output() {
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("1");
    let args: &[&str] = if write { &["--write"] } else { &[] };
    let (ok, text) = generator(args, &registry().to_string());
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    let listings: usize = Scenario::ALL.iter().map(|s| 1 + s.decl().also.len()).sum();
    let rows: usize = Matrix::ALL.iter().map(|m| derived(*m).len()).sum();
    assert_eq!(counts["rows"], listings + rows, "{counts}");
    for matrix in Matrix::ALL {
        assert!(
            !derived(*matrix).is_empty()
                || Scenario::ALL.iter().any(|s| s.decl().matrix == *matrix),
            "{}: a matrix with no row",
            matrix.slug()
        );
    }
}

/// Whether `file` holds a `#[test]` fn named `test`.
fn holds_test(file: &str, test: &str) -> bool {
    static SEEN: LazyLock<Mutex<HashMap<String, HashSet<String>>>> = LazyLock::new(Mutex::default);
    SEEN.lock()
        .expect("test name cache")
        .entry(file.to_string())
        .or_insert_with(|| {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
            let mut names = HashSet::new();
            test_fns_of(
                &std::fs::read_to_string(&path).unwrap_or_default(),
                &mut names,
            );
            names
        })
        .contains(test)
}

/// The files one `files:` entry names: itself, or the matches of its one `*` among its directory's files.
fn expanded(entry: &str) -> Vec<String> {
    let Some((head, tail)) = entry.split_once('*') else {
        return vec![entry.to_string()];
    };
    let (dir, prefix) = head
        .rsplit_once('/')
        .expect("a `*` entry names a directory");
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found: Vec<String> = std::fs::read_dir(root.join(dir))
        .unwrap_or_else(|e| panic!("read {dir}: {e}"))
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| {
            n.len() >= prefix.len() + tail.len() && n.starts_with(prefix) && n.ends_with(tail)
        })
        .map(|n| format!("{dir}/{n}"))
        .collect();
    found.sort();
    found
}

/// What is wrong with the tests a row names outside this crate: one that is no `#[test]` fn of exactly one of its files, or a fn named for a refused column.
fn external_violations(d: &Decl, fns: &HashSet<String>) -> Vec<String> {
    let misplaced = d.externals().into_iter().filter_map(|(files, test)| {
        let held = files
            .iter()
            .flat_map(|f| expanded(f))
            .filter(|file| holds_test(file, &test))
            .count();
        let listed = files.join(" or ");
        match held {
            1 => None,
            0 => Some(format!("{}: `{test}` is no #[test] fn of {listed}", d.id)),
            _ => Some(format!(
                "{}: `{test}` is a #[test] fn of more than one of {listed}",
                d.id
            )),
        }
    });
    let idle = d
        .externals()
        .into_iter()
        .map(|(files, _)| files.into_iter().flat_map(expanded).collect::<Vec<_>>())
        .filter(|files| files.len() > 1)
        .flatten()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|file| !d.externals().iter().any(|(_, test)| holds_test(file, test)))
        .map(|file| format!("{}: {file} holds none of the row's tests", d.id));
    let contradicting = d
        .refused_externals()
        .into_iter()
        .filter(|test| fns.contains(test))
        .map(|test| {
            format!(
                "{}: `fn {test}` exists for a column the capability seam refuses or a gap leaves open",
                d.id
            )
        });
    misplaced.chain(idle).chain(contradicting).collect()
}

#[test]
fn a_starred_file_entry_names_every_file_it_matches() {
    let got = expanded("tests/live/live_cdc_column_grants*.rs");
    assert!(got.len() >= 5, "{got:?}");
    assert!(got.contains(&"tests/live/live_cdc_column_grants.rs".to_string()));
    assert_eq!(expanded("tests/live/no_such*.rs"), Vec::<String>::new());
    assert_eq!(expanded("tests/live/a.rs"), ["tests/live/a.rs"]);
}

#[test]
fn every_scenario_row_has_cells_and_no_body_grades_two_rows() {
    let fns = all_fn_names();
    let mut tests = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for s in Scenario::ALL {
        let d = s.decl();
        if let Some(live) = d.live() {
            assert!(
                bodies.insert((live.file, live.body)),
                "{}: live body `{}` already grades another row",
                d.id,
                live.body
            );
        }
        assert!(
            d.engine_notes_hold(),
            "{}: `gaps:` or `stands:` names an engine twice, one the row has no column for, or gives no reason",
            d.id
        );
        for matrix in std::iter::once(&d.matrix).chain(d.also) {
            assert!(
                ids.insert((*matrix, d.id)),
                "{}: listed twice in one matrix, or a row id declared twice",
                d.id
            );
            assert_eq!(
                matrix_columns(*matrix).0,
                matrix_columns(d.matrix).0,
                "{}: `also:` names a matrix of another axis",
                d.id
            );
        }
        assert!(
            d.flag.is_none() || d.listed_in(Matrix::CliFlag),
            "{}: `flag:` on a row the flag matrix does not list",
            d.id
        );
        let cells = d.cells();
        assert_eq!(
            cells.is_empty(),
            d.open().is_some_and(|why| !why.trim().is_empty()),
            "{}: a row has a cell or a reason it is open",
            d.id
        );
        for cell in &cells {
            assert!(
                tests.insert(cell.test.clone()),
                "{}: body `{}` already grades another row",
                d.id,
                cell.test
            );
        }
        assert_eq!(external_violations(&d, &fns).join("\n"), "");
    }
}

/// A row of per-engine external bodies with no column wrapper, over `needs`.
fn per_source_row(needs: &'static [Capability]) -> Decl {
    Decl {
        matrix: Matrix::PoolSplit,
        also: &[],
        id: "fixture",
        flag: None,
        what: "a fixture",
        codes: &[],
        needs,
        gaps: &[],
        stands: &[],
        oracle: None,
        body: Body::ExternalPerSource(ExternalPerSource {
            files: &["tests/live/chunking_stand.rs"],
            stem: "fixture_stem",
        }),
    }
}

#[test]
fn a_per_engine_external_row_drops_exactly_the_columns_the_seam_refuses() {
    for (needs, row) in [
        (&[][..], per_source_row(&[])),
        (
            &[Capability::RangeSplit][..],
            per_source_row(&[Capability::RangeSplit]),
        ),
    ] {
        let supported: Vec<_> = SourceType::ALL
            .iter()
            .copied()
            .filter(|s| needs.iter().all(|&n| s.refusal(n).is_none()))
            .collect();
        let want: Vec<_> = supported
            .iter()
            .map(|&s| {
                (
                    Some(Column::Source(s)),
                    format!("fixture_stem_{}", s.label()),
                )
            })
            .collect();
        let got: Vec<_> = row
            .cells()
            .into_iter()
            .map(|c| (c.column, c.test))
            .collect();
        assert_eq!(got, want);
        assert_eq!(row.externals().len(), supported.len());
        assert_eq!(
            row.refused_externals().len(),
            2 * (SourceType::ALL.len() - supported.len())
        );
        assert_eq!(row.body.run(want[0].0), Ran::NoSuchCell);
    }
    assert!(
        SourceType::ALL
            .iter()
            .any(|s| s.refusal(Capability::RangeSplit).is_some()),
        "no engine refuses the range split: the dropped-column arm graded nothing"
    );
}

#[test]
fn an_engine_first_row_names_each_test_after_its_column() {
    let mut row = per_source_row(&[Capability::CdcMultiTable]);
    row.body = Body::ExternalSourceFirst(ExternalPerSource {
        files: &["tests/live/chunking_stand.rs"],
        stem: "fixture_stem",
    });
    let named = |columns: &[SourceType]| -> Vec<String> {
        columns
            .iter()
            .map(|s| format!("{}_fixture_stem", s.label()))
            .collect()
    };
    let (supported, refused): (Vec<_>, Vec<_>) = SourceType::ALL
        .iter()
        .copied()
        .partition(|s| s.refusal(Capability::CdcMultiTable).is_none());
    assert!(!refused.is_empty(), "no engine refuses: nothing graded");
    let got: Vec<String> = row.cells().into_iter().map(|c| c.test).collect();
    assert_eq!(got, named(&supported));
    let both: Vec<String> = refused
        .iter()
        .flat_map(|s| {
            let label = s.label();
            [
                format!("fixture_stem_{label}"),
                format!("{label}_fixture_stem"),
            ]
        })
        .collect();
    assert_eq!(row.refused_externals(), both);
    assert_eq!(row.externals().len(), supported.len());
}

#[test]
fn a_row_is_listed_by_its_matrix_and_the_matrices_it_names_and_owes_codes_through_both() {
    let mut row = per_source_row(&[]);
    assert!(row.listed_in(Matrix::PoolSplit) && !row.listed_in(Matrix::FailLoud));
    row.also = &[Matrix::FailLoud];
    assert!(row.listed_in(Matrix::PoolSplit) && row.listed_in(Matrix::FailLoud));
    assert!(!row.listed_in(Matrix::Chunking));
    row.codes = &[codes::STATE_CDC_TABLE_REJOINED];
    let named = [codes::STATE_CDC_TABLE_REJOINED];
    assert!(codes_without_a_row(Matrix::FailLoud, &named, &[row]).is_empty());
    let mut open = row;
    open.body = Body::Open("no test yet");
    assert_eq!(
        codes_without_a_row(Matrix::FailLoud, &named, &[open]),
        [named[0].id]
    );
    row.also = &[];
    assert_eq!(
        codes_without_a_row(Matrix::FailLoud, &named, &[row]),
        [named[0].id]
    );
}

#[test]
fn a_test_name_held_by_two_of_a_rows_files_is_refused() {
    let mut row = per_source_row(&[Capability::RangeSplit]);
    row.body = Body::ExternalPerSource(ExternalPerSource {
        files: &[
            "tests/live/chunking_stand.rs",
            "tests/live/chunking_stand.rs",
        ],
        stem: "stand_chunk_count",
    });
    let found = external_violations(&row, &HashSet::new());
    assert_eq!(found.len(), row.externals().len(), "{found:?}");
    assert!(
        found.iter().all(|v| v.contains("more than one of")),
        "{found:?}"
    );
}

#[test]
fn a_listed_file_that_holds_none_of_the_rows_tests_is_refused() {
    let mut row = per_source_row(&[Capability::RangeSplit]);
    row.body = Body::ExternalPerSource(ExternalPerSource {
        files: &["tests/live/chunking_stand.rs", "tests/live/no_such.rs"],
        stem: "stand_chunk_count",
    });
    let found = external_violations(&row, &HashSet::new());
    assert_eq!(
        found,
        ["fixture: tests/live/no_such.rs holds none of the row's tests"]
    );
}

#[test]
fn the_external_check_names_a_missing_test_and_a_fn_for_a_refused_column() {
    let row = per_source_row(&[Capability::RangeSplit]);
    let refused = row.refused_externals();
    let planted: HashSet<String> = refused.iter().cloned().collect();
    let found = external_violations(&row, &planted);
    let (contradicting, missing): (Vec<_>, Vec<_>) =
        found.iter().partition(|v| v.contains("refuses"));
    assert_eq!(contradicting.len(), refused.len(), "{found:?}");
    assert_eq!(missing.len(), row.externals().len(), "{found:?}");
    let unfiltered = external_violations(&per_source_row(&[]), &HashSet::new());
    assert_eq!(unfiltered.len(), SourceType::ALL.len(), "{unfiltered:?}");
    assert!(
        unfiltered.iter().all(|v| v.contains("is no #[test] fn of")),
        "without `needs:` every column owes its test: {unfiltered:?}"
    );
}

static RAN: Mutex<Vec<Option<Column>>> = Mutex::new(Vec::new());

static RAN_ENGINES: Mutex<Vec<Option<Column>>> = Mutex::new(Vec::new());

/// A fixture body that records the column it ran for.
fn record_column(d: DestinationType) {
    RAN.lock()
        .expect("no test panics holding the lock")
        .push(Some(Column::Destination(d)));
}

/// A fixture body that records the engine it ran for.
fn record_engine(s: SourceType) {
    RAN_ENGINES
        .lock()
        .expect("no test panics holding the lock")
        .push(Some(Column::Source(s)));
}

/// A fixture body that runs once.
fn record_once() {
    RAN.lock()
        .expect("no test panics holding the lock")
        .push(None);
}

#[test]
fn a_destination_body_takes_its_column_and_has_one_cell_per_destination_type() {
    let row = |body| Decl {
        matrix: Matrix::Destination,
        also: &[],
        id: "fixture",
        flag: None,
        what: "a fixture",
        codes: &[],
        needs: &[],
        gaps: &[],
        stands: &[],
        oracle: None,
        body,
    };
    let per_column = row(Body::Destination(record_column));
    let columns: Vec<_> = per_column.cells().iter().map(|c| c.column).collect();
    let all: Vec<_> = DestinationType::ALL
        .iter()
        .copied()
        .map(|d| Some(Column::Destination(d)))
        .collect();
    assert_eq!(columns, all, "one cell per DestinationType::ALL");
    for column in all {
        assert_eq!(per_column.body.run(column), Ran::Ran);
    }
    assert_eq!(per_column.body.run(None), Ran::NoSuchCell);
    let once = row(Body::Once(record_once));
    assert_eq!(once.cells().len(), 1);
    assert_eq!(once.body.run(None), Ran::Ran);
    assert_eq!(
        once.body
            .run(Some(Column::Destination(DestinationType::S3))),
        Ran::NoSuchCell,
        "a row that runs once has no column"
    );
    let elsewhere = row(Body::External(External {
        file: "f.rs",
        test: "t",
    }));
    assert_eq!(elsewhere.body.run(None), Ran::NoSuchCell);
    let ran = RAN.lock().expect("no test panics holding the lock");
    assert_eq!(ran.len(), DestinationType::ALL.len() + 1, "{ran:?}");
}

#[test]
fn a_source_body_takes_its_engine_and_has_one_cell_per_source_type() {
    let row = Decl {
        matrix: Matrix::FailLoud,
        also: &[],
        id: "fixture",
        flag: None,
        what: "a fixture",
        codes: &[],
        needs: &[],
        gaps: &[],
        stands: &[],
        oracle: None,
        body: Body::Source(record_engine),
    };
    let columns: Vec<_> = row.cells().iter().map(|c| c.column).collect();
    let all: Vec<_> = SourceType::ALL
        .iter()
        .copied()
        .map(|s| Some(Column::Source(s)))
        .collect();
    assert_eq!(columns, all, "one cell per SourceType::ALL");
    for column in all {
        assert_eq!(row.body.run(column), Ran::Ran);
    }
    assert_eq!(
        row.body.run(Some(Column::Destination(DestinationType::S3))),
        Ran::NoSuchCell,
        "a source body has no destination column"
    );
    let ran = RAN_ENGINES.lock().expect("no test panics holding the lock");
    assert_eq!(ran.len(), SourceType::ALL.len(), "{ran:?}");
}

/// Every refusal, integrity and internal code of the registry owes the fail-loud matrix a row naming it.
#[test]
fn every_refusal_integrity_and_internal_code_has_a_fail_loud_row() {
    let rows: Vec<Decl> = Scenario::ALL.iter().map(|s| s.decl()).collect();
    let owed = codes::ALL
        .iter()
        .filter(|c| {
            matches!(
                c.kind,
                ErrorKind::Refusal | ErrorKind::Integrity | ErrorKind::Internal
            )
        })
        .count();
    assert!(owed >= 80, "read only {owed} owed codes");
    assert_eq!(
        codes_without_a_row(Matrix::FailLoud, codes::ALL, &rows).join("\n"),
        "",
        "codes of kind refusal, integrity or internal that no fail-loud row names"
    );
}

#[test]
fn the_code_guard_names_a_refusal_with_no_row_and_a_code_whose_kind_changed() {
    let rows: Vec<Decl> = Scenario::ALL.iter().map(|s| s.decl()).collect();
    let probe = |kind| Code {
        id: "RIVET_GUARD_PROBE",
        kind,
        action: "a probe",
    };
    let named = |kind| {
        let mut all = codes::ALL.to_vec();
        all.push(probe(kind));
        codes_without_a_row(Matrix::FailLoud, &all, &rows).contains(&"RIVET_GUARD_PROBE")
    };
    assert!(
        named(ErrorKind::Refusal),
        "a refusal code with no row is named"
    );
    assert!(
        named(ErrorKind::Integrity),
        "an integrity code with no row is named"
    );
    assert!(
        named(ErrorKind::Internal),
        "an internal code with no row is named"
    );
    assert!(!named(ErrorKind::Usage), "a usage code owes no row");
}

/// Every stop with a way out, a refusal or a busy code, has a sabotage row that walks it or counts the walk as a gap.
#[test]
fn every_refusal_and_busy_code_has_a_sabotage_row() {
    let rows: Vec<Decl> = Scenario::ALL.iter().map(|s| s.decl()).collect();
    assert_eq!(
        codes_without_a_row(Matrix::Sabotage, codes::ALL, &rows).join("\n"),
        "",
        "codes of kind refusal or busy that no sabotage row names"
    );
    let named = |kind| {
        let probe = Code {
            id: "RIVET_GUARD_PROBE",
            kind,
            action: "a probe",
        };
        !codes_without_a_row(Matrix::Sabotage, &[probe], &rows).is_empty()
    };
    assert!(named(ErrorKind::Refusal) && named(ErrorKind::Busy));
    assert!(!named(ErrorKind::Integrity) && !named(ErrorKind::Usage));
}

#[test]
fn a_row_open_on_every_engine_has_a_gap_per_column_the_seam_does_not_refuse() {
    let mut row = per_source_row(&[Capability::RangeSplit]);
    row.body = Body::OpenSource("no test yet");
    let supported = SourceType::ALL
        .iter()
        .filter(|s| s.refusal(Capability::RangeSplit).is_none())
        .count();
    let open = row.open_columns();
    assert_eq!(open.len(), supported);
    assert!(open.iter().all(|(_, why)| *why == "no test yet"));
    assert!(row.cells().is_empty() && row.open().is_some());
}
