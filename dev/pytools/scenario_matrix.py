"""Scenario matrices, their wrapper cells and their per-engine live cells, generated from the registry in tests/scenarios/src/attr.rs (design rule 18).

    python3 -m dev.pytools.scenario_matrix (--write | --self-test)
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import contract_cells, generated_regions, scenario_artifacts  # noqa: E402
from dev.pytools.cycle_matrix import AxisError, first_difference  # noqa: E402

BEGIN = generated_regions.SCENARIO
CELLS = generated_regions.SCENARIO_FILE
LIVE = generated_regions.SCENARIO_LIVE
CELLS_HEAD = "//! The generated wrapper cells of the scenario matrices: one test per cell whose body is a fn of tests/scenarios.\n"
MAX_WIDTH = 100
SUITE = "tests/offline_suite.rs"
ARTIFACTS = "docs/scenario-artifact-matrix.yaml"
MOD_LINE = '#[path = "offline/scenario_cells.rs"]\nmod scenario_cells;\n'


def crash_text(crash: dict, columns: list[str]) -> str:
    """One derived crash row: the guarantees its body holds, the engine cells citing one of them, and the engines' other runners."""
    if crash["guarantee"] not in crash["holds"]:
        raise AxisError(f"{crash['id']}: its body does not declare {crash['guarantee']}")
    if not crash["columns"] or not set(crash["columns"]) <= set(columns):
        raise AxisError(f"{crash['id']}: cells {crash['columns']} are not among the columns {columns}")
    cell = f"{{ guarantee: {crash['guarantee']} }}\n"
    out = [f"  - id: {crash['id']}\n    what: {json.dumps(crash['what'], ensure_ascii=False)}\n    holds: [{', '.join(crash['holds'])}]\n"]
    out.extend(f"    {c}: {cell}" for c in crash["columns"])
    if crash["runners"]:
        out.append("    runners:\n")
        out.extend(f"      {r}: {cell}" for r in crash["runners"])
    return "".join(out) + "\n"


def matrix_text(matrix: dict) -> str:
    """The matrix file one registry entry makes."""
    name = matrix["slug"]
    crashes = matrix.get("crashes", [])
    ids = [r["id"] for r in crashes + matrix["rows"]]
    if len(set(ids)) != len(ids):
        raise AxisError(f"{name}: a row id is named twice: {sorted(i for i in ids if ids.count(i) > 1)}")
    out = [matrix["header"], f"axis: {matrix['axis']}\n", f"engines: [{', '.join(matrix['columns'])}]\n", "\nscenarios:\n"]
    out.extend(crash_text(c, matrix["columns"]) for c in crashes)
    for row in matrix["rows"]:
        out.append(f"  - id: {row['id']}\n")
        if row.get("kind"):
            out.append(f"    kind: {row['kind']}\n")
        out.append(f"    what: {json.dumps(row['what'], ensure_ascii=False)}\n")
        if row.get("codes"):
            out.append(f"    code: [{', '.join(row['codes'])}]\n")
        if row.get("needs"):
            out.append(f"    needs: [{', '.join(row['needs'])}]\n")
        if row.get("reads"):
            out.append(f"    reads: {row['reads']}\n")
        if row.get("only"):
            out.append(f"    only: {row['only']}\n")
        oracle = f", oracle: {row['oracle']}" if row.get("oracle") else ""
        if row.get("gap"):
            if row["cells"] or row["axis"] != "once":
                raise AxisError(f"{name}/{row['id']}: an open row has a cell or a column")
            out.append(f"    varies: none\n    cell: {{ gap: {json.dumps(row['gap'], ensure_ascii=False)} }}\n")
        elif row["axis"] == "once":
            (cell,) = row["cells"]
            out.append(f"    varies: none\n    cell: {{ test: {cell['test']}{oracle} }}\n")
        else:
            why = {g["column"]: g["why"] for g in row.get("gaps", [])}
            tests = {c["column"]: c["test"] for c in row["cells"]}
            columns = [c for c in matrix["columns"] if c in tests or c in why]
            whole = [c for c in matrix["columns"] if c == row.get("only") or c in columns or not (row.get("needs") or row.get("reads") or row.get("only"))]
            if columns != whole or [c for c in columns if c in tests] != list(tests) or tests.keys() & why.keys():
                raise AxisError(f"{name}/{row['id']}: cells {list(tests)} and gaps {list(why)} are not the columns {matrix['columns']}")
            out.extend(f"    {c}: {{ gap: {json.dumps(why[c], ensure_ascii=False)} }}\n" if c in why else f"    {c}: {{ test: {tests[c]}{oracle} }}\n" for c in columns)
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def artifact_text(artifacts: dict) -> str:
    """The scenario-artifact matrix the artifact registry makes, in the shape dev/pytools/scenario_artifacts.py reads."""
    out = [artifacts["header"], "version: 1\n\n", f"engines: [{', '.join(artifacts['engines'])}]\n", "\nartifact_classes:\n"]
    for c in artifacts["classes"]:
        out.append(f"  - id: {c['id']}\n    what: {json.dumps(c['what'], ensure_ascii=False)}\n")
    out.append("\nscenarios:\n")
    for row in artifacts["rows"]:
        refused = {engine for engine, _ in row["refused"]}
        gaps = {e: scenario_artifacts.driver_gap(e, row["streams"]) for e in artifacts["engines"] if e not in refused}
        driven = [e for e, why in gaps.items() if why is None]
        if not driven:
            raise AxisError(f"{row['id']}: the runner drives it on no engine")
        out.append(f"  - id: {row['id']}\n    what: {json.dumps(row['what'], ensure_ascii=False)}\n")
        out.append(f"    engines: [{', '.join(driven)}]\n")
        if row["refused"]:
            out.append(f"    refused: {{ {', '.join(f'{engine}: {need}' for engine, need in row['refused'])} }}\n")
        if len(driven) < len(gaps):
            out.append("    gaps:\n")
            out.extend(f"      {e}: {json.dumps(why)}\n" for e, why in gaps.items() if why is not None)
        out.append("    expect:\n")
        out.extend(f"      {key}: {value}\n" for key, value in row["expect"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def runner_text(matrix: dict) -> str:
    """One runner matrix: a cell per runner the row grades itself, its reach, and the seam that carries it for the others."""
    out = [matrix["header"], f"engines: [{', '.join(matrix['columns'])}]\n", "\nscenarios:\n"]
    for row in matrix["rows"]:
        if not row["cells"] or not {c["column"] for c in row["cells"]} <= set(matrix["columns"]):
            raise AxisError(f"{matrix['slug']}/{row['id']}: cells {row['cells']} are not among the columns {matrix['columns']}")
        out.append(f"  - id: {row['id']}\n    what: {json.dumps(row['what'], ensure_ascii=False)}\n    reach: {row['reach']}\n")
        if row["seam"]:
            out.append(f"    seam: {row['seam']}\n")
        out.extend(f"    {c['column']}: {{ {c['kind']}: {c['name']} }}\n" for c in row["cells"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def region_text(matrices: list[dict]) -> str | None:
    """The wrapper tests of every cell whose body is a fn of tests/scenarios, as rustfmt writes them; None when no row has one."""
    tests, uses = [], set()
    for matrix in matrices:
        for row in matrix["rows"]:
            for c in row["cells"]:
                w = c["wrapper"]
                if w is None:
                    continue
                column = "None"
                if w["column"] is not None:
                    column = f"Some(Column::{w['variant']}({w['enum']}::{w['column']}))"
                    uses.add(f"use rivet::config::{w['enum']};")
                call = f"    Scenario::{w['scenario']}.run_cell({column});"
                if len(call) > MAX_WIDTH:
                    raise AxisError(f"{row['id']}: the wrapper line is wider than {MAX_WIDTH} columns")
                tests.append(f"#[test]\nfn {c['test']}() {{\n{call}\n}}\n")
    if not tests:
        return None
    head = "\n".join(sorted(uses | {"use rivet_scenarios::attr::{Column, Scenario};"})) + "\n"
    return head + "\n" + "\n".join(tests)


def cells_text(current: str, matrices: list[dict]) -> str | None:
    """The wrapper file with its region replaced by the generator's output; None when no row has a wrapper and the file must not exist."""
    body = region_text(matrices)
    if body is None:
        return None
    try:
        return generated_regions.with_regions(current, BEGIN, body)
    except ValueError as e:
        raise AxisError(str(e)) from e


def live_rows(registry: dict) -> dict[str, list[dict]]:
    """Each live body file and the cells the registry generates into it, in registry order; a row several matrices list makes its cells once."""
    out: dict[str, list[dict]] = {}
    for matrix in registry["matrices"]:
        for row in matrix["rows"]:
            for c in row["cells"]:
                if c.get("live") and c not in (cells := out.setdefault(c["live"]["file"], [])):
                    cells.append(c)
    return out


def live_files(root: Path, registry: dict) -> dict[str, str]:
    """Each live body file with its one region rewritten: the generated cells, or no region where no row generates into it."""
    rows = live_rows(registry)
    holding = {p.relative_to(root).as_posix() for p in generated_regions.rust_files(root) if LIVE in p.read_text()}
    if not rows and not holding:
        return {}
    known = contract_cells.known(ROOT)
    out = {}
    for rel in sorted(rows.keys() | holding):
        if not (root / rel).is_file():
            raise AxisError(f"{rel}: a row names a live body file that does not exist")
        text = (root / rel).read_text()
        try:
            region = "\n".join(contract_cells.live_cell(ROOT, known, rel, text, c).render() for c in rows.get(rel, [])) or None
            out[rel] = generated_regions.with_regions(text, LIVE, region)
        except ValueError as e:
            raise AxisError(str(e)) from e
    return out


def wanted(root: Path, registry: dict) -> dict[str, str | None]:
    """Every file the registry makes: each matrix file, the wrapper file and each live body file; None marks a file that must be absent."""
    matrices = registry["matrices"]
    cells = root / CELLS
    out = {f"docs/{m['slug']}-matrix.yaml": matrix_text(m) for m in matrices}
    if "artifacts" in registry:
        out[ARTIFACTS] = artifact_text(registry["artifacts"])
    out |= {f"docs/{m['slug']}-matrix.yaml": runner_text(m) for m in registry.get("runners", [])}
    out[CELLS] = cells_text(cells.read_text() if cells.exists() else CELLS_HEAD, matrices)
    return out | live_files(root, registry)


def difference(rel: str, have: str, want: str) -> str:
    """The first differing line of a file, with the row or fn it falls in."""
    message = first_difference(rel, have, want)
    line = int(message.split(":")[1])
    lines = want.splitlines()
    if "committed nothing" in message:
        while line < len(lines) and not lines[line - 1].strip():
            line += 1
        message = f"{rel}:{line}: committed nothing, generated `{lines[line - 1]}`"
    while line < len(lines) and lines[line - 1].startswith("#["):
        line += 1
    named = [m.group(1) for text in lines[:line] if (m := re.match(r"\s*(?:- id: |fn )([\w-]+)", text))]
    return f"{message} (row `{named[-1]}`)" if named else message


def stale(root: Path, registry: dict) -> list[str]:
    """The first difference of each file that is not the generator's output, and every region no generator owns."""
    out = []
    want_all = wanted(root, registry)
    for rel, want in want_all.items():
        path = root / rel
        if want is None:
            if path.exists():
                out.append(f"{rel}: no row has a wrapper, delete this file")
            continue
        have = path.read_text() if path.exists() else ""
        if have != want:
            out.append(difference(rel, have, want))
    suite = root / SUITE
    declared = suite.exists() and MOD_LINE in suite.read_text()
    if (want_all[CELLS] is not None) != declared:
        out.append(f"{SUITE}: the `mod scenario_cells;` declaration must exist exactly when a row has a wrapper")
    owned = {BEGIN: {root / CELLS}, LIVE: {root / rel for rel in live_rows(registry)}}
    return out + [m for m in generated_regions.foreign(root, owned) if f"`{BEGIN}`" in m or f"`{LIVE}`" in m]


def write(root: Path, registry: dict) -> None:
    """Rewrite every file to the generator's output."""
    for rel, text in wanted(root, registry).items():
        if text is None:
            (root / rel).unlink(missing_ok=True)
        else:
            (root / rel).write_text(text)


def cell(column: str | None, test: str, scenario: str | None) -> dict:
    """A fixture cell; a scenario name makes it a wrapped one."""
    wrapper = None if scenario is None else {"scenario": scenario, "variant": "Destination", "enum": "DestinationType", "column": column and column.capitalize()}
    return {"column": column, "test": test, "wrapper": wrapper}


FIXTURE = {
    "matrices": [
        {
            "slug": "destination",
            "header": "# header\n\n",
            "axis": "DestinationType",
            "columns": ["local", "s3"],
            "rows": [
                {"id": "a_once", "kind": "behaviour", "what": "one body", "axis": "once", "cells": [cell(None, "a_once", "AOnce")]},
                {"id": "a_external", "what": "a body elsewhere", "axis": "once", "cells": [cell(None, "t_external", None)]},
                {"id": "a_coded_external", "what": "a body elsewhere that raises codes", "axis": "once", "codes": ["RIVET_A", "RIVET_B"], "cells": [cell(None, "t_one", None)]},
                {"id": "a_per_column", "what": "one body, a cell per column", "axis": "columns", "cells": [cell("local", "a_per_column_on_local", "APerColumn"), cell("s3", "a_per_column_on_s3", "APerColumn")]},
                {"id": "a_needing", "what": "bodies elsewhere, a column refused", "axis": "columns", "needs": ["range_split"], "cells": [cell("local", "t_each_local", None)]},
                {"id": "an_open", "what": "no test yet", "axis": "once", "gap": "no stand: \"x\"", "cells": []},
                {"id": "a_part_open", "what": "one column has no test yet", "axis": "columns", "gaps": [{"column": "local", "why": "no \"y\""}], "cells": [cell("s3", "t_part_s3", None)]},
                {"id": "a_reading", "what": "a kind one column has", "axis": "columns", "reads": "uuid", "oracle": "independent", "cells": [cell("s3", "t_uuid_s3", None)]},
                {"id": "an_only", "what": "an option of one column", "axis": "columns", "only": "s3", "cells": [cell("s3", "t_only_s3", None)]},
                {"id": "a_graded_once", "what": "a graded reader", "axis": "once", "oracle": "independent", "cells": [cell(None, "t_graded", None)]},
            ],
        }
    ]
}


LIVE_FILE = "tests/live/fixture.rs"
LIVE_BODIES = """use crate::common::*;
use rivet::config::SourceType;

/// A body over the engine.
fn holds(kind: SourceType) {
    let _ = kind;
}

/// A body over the engine and its state.
fn keeps(kind: SourceType, state: &StateCell) {
    let _ = (kind, state);
}

/// A body that takes no engine.
fn loose(flag: bool) {
    let _ = flag;
}
"""


def live_registry(body: str, stem: str, variants: list[str]) -> dict:
    """A fixture registry of one row whose cells live in `LIVE_FILE`, one per variant."""
    cells = [{"column": v.lower(), "test": f"{stem}_{v.lower()}", "wrapper": None, "live": {"file": LIVE_FILE, "body": body, "variant": v}} for v in variants]
    return {"matrices": [{"slug": "live", "header": "# header\n\n", "axis": "SourceType", "columns": [v.lower() for v in variants], "rows": [{"id": stem, "what": "one live body", "axis": "columns", "cells": cells}]}]}


def live_self_test() -> None:
    """The live cells over a fixture: the region written, each way it goes stale and each body refused."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs").mkdir()
        (root / "tests/live").mkdir(parents=True)
        (root / "tests/offline").mkdir()
        (root / SUITE).write_text("// suite\n")
        (root / LIVE_FILE).write_text(LIVE_BODIES)
        plain = live_registry("holds", "a_row", ["Postgres", "Oracle"])
        write(root, plain)
        assert stale(root, plain) == [], stale(root, plain)
        text = (root / LIVE_FILE).read_text()
        assert "fn a_row_postgres() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    holds(SourceType::Postgres)\n}\n" in text, text
        assert '#[cfg(feature = "oracle")]\n#[test]\n#[ignore = "live: requires docker compose stand"]\nfn a_row_oracle()' in text, text
        cell = text[text.index("#[test]") : text.index('#[cfg(feature = "oracle")]')]
        (root / LIVE_FILE).write_text(text.replace(cell, ""))
        assert "(row `a_row_postgres`)" in stale(root, plain)[0], stale(root, plain)
        (root / LIVE_FILE).write_text(text.replace("holds(SourceType::Oracle)", "holds(SourceType::Postgres)"))
        assert "(row `a_row_oracle`)" in stale(root, plain)[0], stale(root, plain)
        (root / LIVE_FILE).write_text(text)
        grown = live_registry("holds", "a_row", ["Mysql", "Oracle"])
        assert any(LIVE_FILE in m and "a_row_mysql" in m for m in stale(root, grown)), stale(root, grown)
        kept = live_registry("keeps", "b_row", ["Mysql"])
        write(root, kept)
        text = (root / LIVE_FILE).read_text()
        assert "fn b_row_mysql(state: &StateCell) {\n    let _driven = Driven::stack(SourceType::Mysql);\n    keeps(SourceType::Mysql, state)\n}\nstate_cells!(fn b_row_mysql);\n" in text and "a_row" not in text, text
        twice = {"matrices": kept["matrices"] + [dict(kept["matrices"][0], slug="also")]}
        assert live_files(root, twice) == live_files(root, kept), "a row two matrices list makes its cells once"
        stood = live_registry("holds", "d_row", ["Mysql", "Mongo"])
        stood["matrices"][0]["rows"][0]["cells"][1]["stand"] = "live+gate-only: a replica"
        text = live_files(root, stood)[LIVE_FILE]
        assert '#[ignore = "live+gate-only: a replica"]\nfn d_row_mongo() {\n    let _driven = Driven::gate_only(' in text and text.count("a replica") == 1, text
        none = {"matrices": [dict(kept["matrices"][0], rows=[])]}
        assert any(LIVE_FILE in m for m in stale(root, none)), "a region no row generates is stale"
        write(root, none)
        assert (root / LIVE_FILE).read_text().rstrip() == LIVE_BODIES.rstrip(), "the region is dropped"
        for case, body in {"a body the file does not define": "renamed", "a body that takes no engine": "loose"}.items():
            try:
                wanted(root, live_registry(body, "c_row", ["Mysql"]))
            except AxisError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")


ARTIFACT_FIXTURE = {
    "header": "# header\n\n",
    "engines": ["postgres", "mongo"],
    "classes": [{"id": "parts_on_disk", "what": "the parts"}, {"id": "success_marker", "what": "the marker"}],
    "rows": [
        {"id": "a_clean", "what": "one: \"run\"", "refused": [], "streams": True, "expect": [["parts_on_disk", '">0"'], ["success_marker", "1"]]},
        {"id": "a_needing", "what": "a refused engine", "refused": [["mongo", "mode_chunked"]], "streams": False, "expect": [["parts_on_disk", "[]"]]},
    ],
}


def artifact_self_test() -> None:
    """The artifact matrix over a fixture, read back by the runner that executes it."""
    text = artifact_text(ARTIFACT_FIXTURE)
    declared, classes, (clean, needing) = scenario_artifacts.parse_matrix(text)
    assert (declared, classes) == (["postgres", "mongo"], ["parts_on_disk", "success_marker"]), text
    assert (clean.engines, clean.gaps, clean.expect) == (["postgres"], {"mongo": scenario_artifacts.driver_gap("mongo", True)}, {"parts_on_disk": ">0", "success_marker": "1"}), clean
    assert (needing.engines, needing.gaps, needing.expect) == (["postgres"], {}, {"parts_on_disk": "[]"}), needing
    assert "    engines: [postgres]\n    refused: { mongo: mode_chunked }\n    expect:\n" in text, text
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs").mkdir()
        (root / "tests/offline").mkdir(parents=True)
        (root / SUITE).write_text("// suite\n")
        registry = {"matrices": [], "artifacts": ARTIFACT_FIXTURE}
        write(root, registry)
        assert stale(root, registry) == [], stale(root, registry)
        (root / ARTIFACTS).write_text(text.replace("success_marker: 1", "success_marker: 0"))
        assert "(row `a_clean`)" in stale(root, registry)[0], stale(root, registry)
    nowhere = dict(ARTIFACT_FIXTURE, engines=["oracle"], rows=ARTIFACT_FIXTURE["rows"][:1])
    try:
        artifact_text(nowhere)
    except AxisError:
        return
    raise AssertionError("a scenario the runner drives nowhere: generated without a refusal")


RUNNER_FIXTURE = {
    "slug": "runner",
    "header": "# header\n\n",
    "columns": ["single", "cdc"],
    "rows": [
        {"id": "a_carried", "what": "a \"seam\"", "reach": "every", "seam": "job_tail", "cells": [{"column": "single", "kind": "test", "name": "t_one"}]},
        {"id": "a_stream", "what": "a stream", "reach": "stream", "seam": None, "cells": [{"column": "cdc", "kind": "guarantee", "name": "Kept"}]},
    ],
}


def runner_self_test() -> None:
    """A runner matrix: its text, and each registry it refuses."""
    text = runner_text(RUNNER_FIXTURE)
    assert text == '# header\n\nengines: [single, cdc]\n\nscenarios:\n  - id: a_carried\n    what: "a \\"seam\\""\n    reach: every\n    seam: job_tail\n    single: { test: t_one }\n\n  - id: a_stream\n    what: "a stream"\n    reach: stream\n    cdc: { guarantee: Kept }\n', text
    row = RUNNER_FIXTURE["rows"][0]
    for case, cells in {"a row with no cell": [], "a column the matrix does not have": [dict(row["cells"][0], column="gcs")]}.items():
        try:
            runner_text(dict(RUNNER_FIXTURE, rows=[dict(row, cells=cells)]))
        except AxisError:
            continue
        raise AssertionError(f"{case}: generated without a refusal")


def crash_self_test() -> None:
    """A derived crash row: its text, and each registry it refuses."""
    crash = {"id": "a_crash", "what": "a hook", "holds": ["One", "Two"], "guarantee": "Two", "columns": ["local"], "runners": ["s3_other"]}
    entry = dict(FIXTURE["matrices"][0], crashes=[crash])
    text = matrix_text(entry)
    assert '  - id: a_crash\n    what: "a hook"\n    holds: [One, Two]\n    local: { guarantee: Two }\n    runners:\n      s3_other: { guarantee: Two }\n\n  - id: a_once\n' in text, text
    assert "runners:" not in crash_text(dict(crash, runners=[]), ["local"]), "a row with no other runner has no `runners:`"
    cases = {"a guarantee the body does not declare": {"guarantee": "Three"}, "a column the matrix does not have": {"columns": ["gcs"]}, "a row with no cell": {"columns": []}, "a row named twice": {"id": "a_once"}}
    for case, change in cases.items():
        try:
            matrix_text(dict(entry, crashes=[dict(crash, **change)]))
        except AxisError:
            continue
        raise AssertionError(f"{case}: generated without a refusal")


def self_test() -> None:
    """The generator over a fixture: what it writes, the stale file it names and each registry it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs").mkdir()
        (root / "tests/offline").mkdir(parents=True)
        (root / SUITE).write_text("// suite\n")
        assert "destination-matrix.yaml:" in stale(root, FIXTURE)[0], "a missing matrix is stale"
        write(root, FIXTURE)
        assert any("mod scenario_cells" in m for m in stale(root, FIXTURE)), "a wrapper file whose mod line is missing is stale"
        (root / SUITE).write_text(f"// suite\n{MOD_LINE}")
        assert stale(root, FIXTURE) == [], stale(root, FIXTURE)
        text = (root / "docs/destination-matrix.yaml").read_text()
        assert "    varies: none\n    cell: { test: a_once }\n" in text and "    cell: { test: t_external }\n" in text, text
        assert "    code: [RIVET_A, RIVET_B]\n    varies: none\n    cell: { test: t_one }\n" in text, text
        assert "    local: { test: a_per_column_on_local }\n    s3: { test: a_per_column_on_s3 }\n" in text and "na:" not in text, text
        rust = (root / CELLS).read_text()
        assert "Scenario::APerColumn.run_cell(Some(Column::Destination(DestinationType::S3)));" in rust and "Scenario::AOnce.run_cell(None);" in rust, rust
        assert '  - id: a_once\n    kind: behaviour\n    what: "one body"\n' in text and text.count("kind:") == 1, text
        assert "    needs: [range_split]\n    local: { test: t_each_local }\n" in text and "t_each_s3" not in text, text
        assert "    only: s3\n    s3: { test: t_only_s3 }\n" in text and "t_only_local" not in text, text
        assert "    reads: uuid\n    s3: { test: t_uuid_s3, oracle: independent }\n" in text and "    cell: { test: t_graded, oracle: independent }\n" in text, text
        assert '  - id: an_open\n    what: "no test yet"\n    varies: none\n    cell: { gap: "no stand: \\"x\\"" }\n' in text, text
        assert '    local: { gap: "no \\"y\\"" }\n    s3: { test: t_part_s3 }\n' in text, text
        assert "t_external" not in rust and "t_each" not in rust, "a body elsewhere has no wrapper"
        (root / "docs/destination-matrix.yaml").write_text(text.replace("a_per_column_on_s3", "other"))
        assert "(row `a_per_column`)" in stale(root, FIXTURE)[0], stale(root, FIXTURE)
        (root / "docs/destination-matrix.yaml").write_text(text)
        (root / CELLS).write_text(rust.replace("run_cell(None)", "run_cell(Some(Column::Destination(DestinationType::S3)))"))
        assert "(row `a_once`)" in stale(root, FIXTURE)[0], stale(root, FIXTURE)
        (root / CELLS).write_text(rust)
        rows = FIXTURE["matrices"][0]["rows"]
        grown = {"matrices": [dict(FIXTURE["matrices"][0], rows=rows + [dict(rows[0], id="a_new_row")])]}
        assert "(row `a_new_row`)" in stale(root, grown)[0], stale(root, grown)
        none = {"matrices": [dict(FIXTURE["matrices"][0], rows=[rows[1]])]}
        write(root, none)
        assert not (root / CELLS).exists(), "no wrapper, no file"
        assert any("mod scenario_cells" in m for m in stale(root, none)), "a mod line with no file is stale"
        (root / SUITE).write_text("// suite\n")
        assert stale(root, none) == [], stale(root, none)
        (root / CELLS).write_text(CELLS_HEAD)
        assert any(CELLS in m and "delete" in m for m in stale(root, none)), "an empty wrapper file is stale"
    entry = FIXTURE["matrices"][0]
    short = {"matrices": [dict(entry, rows=[dict(entry["rows"][3], cells=entry["rows"][3]["cells"][:1])])]}
    twice = {"matrices": [dict(entry, rows=[entry["rows"][0], entry["rows"][0]])]}
    needing = entry["rows"][4]
    graded = {"matrices": [dict(entry, rows=[dict(entry["rows"][5], cells=entry["rows"][0]["cells"])])]}
    unknown = {"matrices": [dict(entry, rows=[dict(needing, cells=[cell("gcs", "t_each_gcs", None)])])]}
    disordered = {"matrices": [dict(entry, rows=[dict(needing, cells=[cell("s3", "t_each_s3", None), cell("local", "t_each_local", None)])])]}
    part = entry["rows"][6]
    both = {"matrices": [dict(entry, rows=[dict(part, gaps=part["gaps"] + [{"column": "s3", "why": "z"}])])]}
    cases = {"an open row with a test": graded, "an open column with a test": both, "a row with a missing column": short, "a row named twice": twice, "a column the matrix does not have": unknown, "columns out of order": disordered}
    for case, registry in cases.items():
        try:
            matrix_text(registry["matrices"][0])
        except AxisError:
            continue
        raise AssertionError(f"{case}: generated without a refusal")
    crash_self_test()
    runner_self_test()
    live_self_test()
    print("scenario_matrix self-test: ok")


def main(argv: list[str]) -> int:
    """Check or write from the registry on stdin, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
            artifact_self_test()
            return 0
        if argv not in ([], ["--write"]):
            print(__doc__, file=sys.stderr)
            return 2
        registry = json.load(sys.stdin)
        if argv == ["--write"]:
            write(ROOT, registry)
        bad = stale(ROOT, registry)
        if bad:
            print("\n".join(bad), file=sys.stderr)
            print("the committed files are not the generator's output: RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix", file=sys.stderr)
            return 1
        rows = [r for m in registry["matrices"] for r in m["rows"]]
        print(json.dumps({"rows": len(rows), "cells": sum(len(r["cells"]) for r in rows)}, sort_keys=True))
    except (AxisError, contract_cells.MatrixError) as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
