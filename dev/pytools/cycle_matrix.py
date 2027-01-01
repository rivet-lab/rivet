"""docs/cycle-matrix.yaml and its engine cells, generated from the product's axes (ADR-0042 D8, ADR-0043 H11).

A row is one `ExportMode` x one `ExportTarget`; a column is one `SourceType`. A cell is absent where the capability seam
refuses the row's mode on that engine; a CDC cell into a warehouse `rivet load` writes, for an engine whose stream the seam
refuses to load, grades that refusal (`oracle: fail_loud`). Every present cell is one generated `#[test]` in
tests/live/live_three_cycles.rs that calls its row's one body: `batch_cycles(mode, target, kind)` for a batch mode and
`cdc_cycles(target, kind)` for the `cdc` mode; a fail-loud cell calls the seam-refusal body `cdc_load_refused(target, kind)`.

The axes come from the compiled product on stdin (tests/offline/cycle_matrix_guard.rs builds them from `ExportMode::ALL`,
`ExportTarget::ALL`, `LoadTargetKind::ALL`, `SourceType::ALL` and `capability_cells()`); the Rust variant names come from the
product's own label tables.

    <axes JSON> | python3 -m dev.pytools.cycle_matrix            # the matrix and the cells equal the output; the counts as JSON
    <axes JSON> | python3 -m dev.pytools.cycle_matrix --write    # rewrite both
    python3 -m dev.pytools.cycle_matrix --self-test
    RIVET_CYCLE_MATRIX_WRITE=1 cargo test --test offline_suite cycle_matrix   # the guard pipes the axes and writes
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import generated_regions  # noqa: E402
from dev.pytools.contract_cells import engines, features  # noqa: E402
from dev.pytools.registry import stand_entries  # noqa: E402

MATRIX = "docs/cycle-matrix.yaml"
CELLS = generated_regions.CYCLE_FILE
STREAM_MODE = "cdc"
MODE_TABLE = ("crates/rivet-config/src/config/export.rs", "fn as_str")
TARGET_TABLE = ("crates/rivet-core/src/types/target.rs", "pub fn label")
SELF_ARM = re.compile(r'Self::(\w+) => \{?\s*"(\w+)"')
BEGIN = generated_regions.CYCLE
FN_CALL_WIDTH = 60
TEST_FN = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\]\n)*fn (\w+)\(", re.M)

HEADER = """\
# Cycle matrix: the same config on the same state, three times: the whole source, then an
# unchanged source, then a delta. GENERATED, do not edit: `RIVET_CYCLE_MATRIX_WRITE=1 cargo test
# --test offline_suite cycle_matrix` (dev/pytools/cycle_matrix.py over the product's axes).
#
# Row = one `ExportMode` x one `ExportTarget`; column = one `SourceType`. A row needs its mode, so
# a column the capability seam refuses that mode on is absent. Every cell calls its row's one body
# (tests/live/live_three_cycles.rs), `batch_cycles` or `cdc_cycles`: a whole-table mode lands
# the whole table every cycle, a cursor mode lands nothing on the idle cycle and exactly the delta
# on the third, a CDC stream lands the snapshot, nothing, then exactly the changes. A CDC cell into
# a warehouse `rivet load` writes, on an engine whose stream the seam refuses to load, grades that
# refusal instead (`oracle: fail_loud`, the body `cdc_load_refused`). The warehouse is asked for metadata between cycles and read
# for values once, after the last cycle, through a client the loader does not use.

"""


class AxisError(ValueError):
    """An axis the generator cannot turn into rows."""


def variants(root: Path, table: tuple[str, str]) -> dict[str, str]:
    """`label -> variant` of a product label table: the `Self::X => "x"` arms of one fn."""
    rel, head = table
    text = (root / rel).read_text()
    start = text.find(head)
    if start < 0:
        raise AxisError(f"{rel} has no `{head}`")
    arms = SELF_ARM.findall(text[start : text.find("\n    }\n", start)])
    if not arms:
        raise AxisError(f"{rel} `{head}` has no `Self::X => \"x\"` arm")
    return {label: variant for variant, label in arms}


def named(labels: list[str], table: dict[str, str], what: str) -> list[tuple[str, str]]:
    """`(label, variant)` of each label, in the axis order; a label the table lacks is an error."""
    missing = [label for label in labels if label not in table]
    if missing:
        raise AxisError(f"{what} {missing} have no arm in the product's label table")
    return [(label, table[label]) for label in labels]


def source_entry(stand: dict[str, dict], key: str, stream: bool) -> str:
    """The stand service a cell of engine `key` reads: its cdc source for a stream (the one marked `stream: true` where it holds several), else (and where it has none) its primary source."""
    mine = {n: e for n, e in stand.items() if e["source"] and e["subject"].get("engine") == key}
    found = [n for n, e in mine.items() if e["role"] == "cdc"] if stream else []
    if len(found) > 1:
        marked = [n for n in found if mine[n]["stream_source"]]
        if len(marked) != 1:
            raise AxisError(f"engine {key}: cdc sources {found} hold {len(marked)} entries marked `stream: true`, want exactly 1")
        found = marked
    found = found or [n for n, e in mine.items() if e["primary_source"]]
    if len(found) != 1:
        raise AxisError(f"engine {key}: the stand holds {found or 'no'} {'cdc' if stream else 'primary'} source entry")
    return found[0]


# The stand service that reads a target which is files at the destination and no service of its own.
READ_BY = {"iceberg": "duckdb"}


def reason(axes: dict, stand: dict[str, dict], key: str, stream: bool, target: str, target_v: str) -> str:
    """The cell's ignore reason: the need markers (tests/common/need.rs) of its source entry and of its target's stand entry, or the target's credentials when the stand holds none."""
    marker = {service: name for name, service in axes["stand_needs"]}
    src = source_entry(stand, key, stream)
    target = READ_BY.get(target, target)
    if src not in marker or (target in stand and target not in marker):
        raise AxisError(f"no need marker in tests/common/need.rs for {src if src not in marker else target}")
    return f"live: needs {marker[src]} + {marker[target] if target in stand else target_v + ' creds'}"


def cells(root: Path, axes: dict, stand: dict[str, dict] | None = None) -> list[dict]:
    """Every row: its id, the capability it needs and its cells as `(key, variant, mode, target, fail_loud, gated)`."""
    modes = named(axes["modes"], variants(root, MODE_TABLE), "modes")
    targets = named(axes["targets"], variants(root, TARGET_TABLE), "targets")
    keyed = {key: variant for variant, key in engines(root)}
    kinds = named(axes["engines"], keyed, "engines")
    gated = features(root)
    refused = {(r["engine"], r["capability"]) for r in axes["refused"]}
    stand = stand_entries() if stand is None else stand
    rows = []
    for mode, mode_v in modes:
        for target, target_v in targets:
            need = f"mode_{mode}"
            row = {"id": f"cycle_{mode}_{target}", "needs": need, "cells": []}
            for key, kind_v in kinds:
                if (key, need) in refused:
                    continue
                stream = mode == STREAM_MODE
                fail_loud = stream and target in axes["load_targets"] and (key, f"cdc_load_{target}") in refused
                body, args = ("batch_cycles", [f"ExportMode::{mode_v}"])
                if stream:
                    body, args = ("cdc_load_refused" if fail_loud else "cdc_cycles", [])
                row["cells"].append(
                    {
                        "key": key,
                        "name": f"{mode}_into_{target}_three_cycles_{key}",
                        "body": body,
                        "args": [*args, f"ExportTarget::{target_v}", f"SourceType::{kind_v}"],
                        "fail_loud": fail_loud,
                        "gated": key in gated,
                        "reason": reason(axes, stand, key, stream, target, target_v),
                    }
                )
            rows.append(row)
    return rows


def matrix_text(axes: dict, rows: list[dict]) -> str:
    """The matrix file the rows make."""
    width = max(len(k) for k in axes["engines"])
    out = [HEADER, "axis: SourceType\n", f"engines: [{', '.join(axes['engines'])}]\n", "\nscenarios:\n"]
    for row in rows:
        out.append(f"  - id: {row['id']}\n    needs: [{row['needs']}]\n")
        for c in row["cells"]:
            loud = ", oracle: fail_loud" if c["fail_loud"] else ""
            out.append(f"    {(c['key'] + ':').ljust(width + 1)} {{ test: {c['name']}{loud} }}\n")
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def call(body: str, args: list[str]) -> str:
    """The body's call as rustfmt writes it: on one line while its arguments fit `fn_call_width`, one per line after."""
    joined = ", ".join(args)
    if len(joined) <= FN_CALL_WIDTH:
        return f"    {body}({joined})"
    return f"    {body}(\n" + "".join(f"        {a},\n" for a in args) + "    )"


def region_text(rows: list[dict]) -> str:
    """The generated cells, one `#[test]` per present cell, as rustfmt writes them."""
    out = []
    for row in rows:
        for c in row["cells"]:
            gate = f'#[cfg(feature = "{c["key"]}")]\n' if c["gated"] else ""
            out.append(f'{gate}#[test]\n#[ignore = "{c["reason"]}"]\nfn {c["name"]}() {{\n{call(c["body"], c["args"])}\n}}\n')
    return "\n".join(out)


def region(text: str) -> str | None:
    """The one generated region of a file's text, or None when it has none; a second region is refused."""
    found = generated_regions.of(text, BEGIN)
    if len(found) > 1:
        raise AxisError(f"{len(found)} `{BEGIN}` regions in one file")
    return found[0].body if found else None


def with_region(text: str, body: str) -> str:
    """`text` with its region replaced by `body`, appended at the end when absent."""
    try:
        return generated_regions.with_regions(text, BEGIN, body)
    except ValueError as e:
        raise AxisError(str(e)) from e


def first_difference(rel: str, have: str, want: str) -> str:
    """The first line where `have` differs from `want`, named by file and line."""
    a, b = have.splitlines(), want.splitlines()
    for i, (x, y) in enumerate(zip(a, b), 1):
        if x != y:
            return f"{rel}:{i}: committed `{x}`, generated `{y}`"
    n = min(len(a), len(b)) + 1
    if len(a) > len(b):
        return f"{rel}:{n}: committed `{a[n - 1]}`, generated nothing"
    return f"{rel}:{n}: committed nothing, generated `{b[n - 1]}`"


def wanted(root: Path, axes: dict) -> dict[str, str]:
    """The matrix text and the cell file's text the axes make."""
    rows = cells(root, axes)
    return {MATRIX: matrix_text(axes, rows), CELLS: with_region((root / CELLS).read_text(), region_text(rows))}


def stale(root: Path, axes: dict) -> list[str]:
    """The first difference of each file whose committed text is not the generator's output, and every region of the tree no generator owns (the contract cells' own check judges theirs)."""
    differ = [first_difference(rel, (root / rel).read_text(), text) for rel, text in wanted(root, axes).items() if (root / rel).read_text() != text]
    return differ + generated_regions.foreign(root, {BEGIN: {root / CELLS}, generated_regions.RULE: {root / generated_regions.RULE_FILE}, generated_regions.SCENARIO: {root / generated_regions.SCENARIO_FILE}})


def write(root: Path, axes: dict) -> None:
    """Rewrite the matrix and the cells to the generator's output."""
    for rel, text in wanted(root, axes).items():
        if (root / rel).read_text() != text:
            (root / rel).write_text(text)


def counts(root: Path, axes: dict) -> dict[str, int]:
    """The rows, the generated cells and the fail-loud cells."""
    rows = cells(root, axes)
    every = [c for row in rows for c in row["cells"]]
    return {"rows": len(rows), "cells": len(every), "fail_loud": sum(c["fail_loud"] for c in every)}


FIXTURE_AXES = {
    "modes": ["full", "cdc"],
    "targets": ["bigquery", "duckdb"],
    "load_targets": ["bigquery"],
    "engines": ["postgres", "oracle"],
    "refused": [{"engine": "oracle", "capability": "cdc_load_bigquery"}, {"engine": "oracle", "capability": "mode_full"}],
    "stand_needs": [["Postgres", "postgres"], ["PostgresCdc", "postgres-cdc"], ["Oracle", "oracle"], ["DuckDb", "duckdb"]],
}
FIXTURE_RS = "use crate::common::*;\n\n/// A body.\nfn batch_cycles(m: ExportMode, t: ExportTarget, k: SourceType) {}\n"


def fixture(root: Path) -> None:
    """A tree at `root` with two modes, two targets, two engines, an `oracle` feature and a cell file without a region."""
    (root / "crates/rivet-core/src/types").mkdir(parents=True)
    (root / "crates/rivet-config/src/config").mkdir(parents=True)
    (root / "crates/rivet-core/src/engine.rs").write_text(
        'fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n'
    )
    (root / MODE_TABLE[0]).write_text('    fn as_str(self) {\n        match self {\n            Self::Full => "full",\n            Self::Cdc => "cdc",\n        }\n    }\n')
    (root / TARGET_TABLE[0]).write_text(
        '    pub fn label(self) {\n        match self {\n            Self::DuckDb => "duckdb",\n            Self::BigQuery => "bigquery",\n        }\n    }\n'
    )
    (root / "Cargo.toml").write_text('[features]\ndefault = ["oracle"]\noracle = []\n')
    (root / "tests/live").mkdir(parents=True)
    (root / CELLS).write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / MATRIX).write_text("scenarios: []\n")


def self_test() -> None:
    """The generator over a fixture: what it writes, each stale file it names, and each axis it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root)
        assert [s.split(":")[0] for s in stale(root, FIXTURE_AXES)] == [MATRIX, CELLS], stale(root, FIXTURE_AXES)
        write(root, FIXTURE_AXES)
        assert stale(root, FIXTURE_AXES) == [], stale(root, FIXTURE_AXES)
        assert counts(root, FIXTURE_AXES) == {"rows": 4, "cells": 6, "fail_loud": 1}, counts(root, FIXTURE_AXES)
        matrix = (root / MATRIX).read_text()
        assert "  - id: cycle_full_duckdb\n    needs: [mode_full]\n    postgres: { test: full_into_duckdb_three_cycles_postgres }\n\n" in matrix, matrix
        assert "    oracle:   { test: cdc_into_bigquery_three_cycles_oracle, oracle: fail_loud }\n" in matrix, matrix
        assert "    oracle:   { test: cdc_into_duckdb_three_cycles_oracle }\n" in matrix, matrix
        assert "full_into_duckdb_three_cycles_oracle" not in matrix, "a cell the seam refuses is absent"
        text = (root / CELLS).read_text()
        assert text.startswith(FIXTURE_RS), text
        cell = '#[cfg(feature = "oracle")]\n#[test]\n#[ignore = "live: needs Oracle + BigQuery creds"]\nfn cdc_into_bigquery_three_cycles_oracle() {\n'
        assert cell + "    cdc_load_refused(ExportTarget::BigQuery, SourceType::Oracle)\n}\n" in text, text
        assert '#[ignore = "live: needs Postgres + DuckDb"]\nfn full_into_duckdb_three_cycles_postgres()' in text, text
        assert '#[ignore = "live: needs PostgresCdc + DuckDb"]\nfn cdc_into_duckdb_three_cycles_postgres()' in text, text
        assert "fn cdc_into_duckdb_three_cycles_oracle() {\n    cdc_cycles(ExportTarget::DuckDb, SourceType::Oracle)\n}\n" in text, text
        wide = "    batch_cycles(\n        ExportMode::Full,\n        ExportTarget::BigQuery,\n        SourceType::Postgres,\n    )\n}\n"
        assert "fn full_into_bigquery_three_cycles_postgres() {\n" + wide in text, text
        assert TEST_FN.findall(region(text) or "") == [r["name"] for r in (c for row in cells(root, FIXTURE_AXES) for c in row["cells"])]
        extra = root / "tests/live/other.rs"
        (root / CELLS).write_text(text + f"{BEGIN}\nfn hand_postgres() {{}}\n{generated_regions.CLOSE}\n")
        assert any("a second" in s for s in stale(root, FIXTURE_AXES)), "a second region in the cell file is stale"
        (root / CELLS).write_text(text)
        extra.write_text(f"{BEGIN}\nfn hand_postgres() {{}}\n{generated_regions.CLOSE}\n")
        assert any(s.startswith("tests/live/other.rs") for s in stale(root, FIXTURE_AXES)), "a cycle region in another file is stale"
        extra.write_text("// @generated begin: x\nfn hand_postgres() {}\n// @generated end\n")
        assert any("no generator's marker" in s for s in stale(root, FIXTURE_AXES)), "a region of an unowned marker is stale"
        extra.unlink()
        (root / CELLS).write_text(text.replace("fn full_into_duckdb_three_cycles_postgres() {\n    batch_cycles(ExportMode::Full, ExportTarget::DuckDb, SourceType::Postgres)\n}\n", ""))
        gone = stale(root, FIXTURE_AXES)
        assert len(gone) == 1 and gone[0].startswith(f"{CELLS}:"), "a deleted cell leaves the cell file stale"
        write(root, FIXTURE_AXES)
        (root / MATRIX).write_text((root / MATRIX).read_text().replace(", oracle: fail_loud", ""))
        assert stale(root, FIXTURE_AXES)[0].startswith(f"{MATRIX}:"), "a hand edit of the matrix is stale"
        write(root, FIXTURE_AXES)
        grown = dict(FIXTURE_AXES, refused=[{"engine": "oracle", "capability": "cdc_load_bigquery"}])
        assert any("full_into_bigquery_three_cycles_oracle" in s for s in stale(root, grown)), "an engine the seam stops refusing gains its cells"
    refused = {
        "a mode with no label arm": dict(FIXTURE_AXES, modes=["full", "chunked"]),
        "a target with no label arm": dict(FIXTURE_AXES, targets=["snowflake"]),
        "an engine that is not a SourceType": dict(FIXTURE_AXES, engines=["postgres", "db2"]),
        "a stand entry with no need marker": dict(FIXTURE_AXES, stand_needs=[["Postgres", "postgres"], ["Oracle", "oracle"], ["DuckDb", "duckdb"]]),
    }
    for case, axes in refused.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp))
            try:
                cells(Path(tmp), axes)
            except AxisError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    entry = lambda role, **kw: {"source": True, "subject": {"engine": "pg"}, "role": role, "primary_source": False, "stream_source": False, "profile": "", **kw}  # noqa: E731
    base = {"batch": entry("batch", primary_source=True), "c1": entry("cdc", profile="cdc"), "c2": entry("cdc", profile="cdc-standby")}
    assert source_entry(base, "pg", stream=False) == "batch"
    assert source_entry({"batch": base["batch"], "c1": base["c1"]}, "pg", stream=True) == "c1", "one cdc source needs no mark"
    assert source_entry({"batch": base["batch"]}, "pg", stream=True) == "batch", "no cdc source falls back to the primary"
    assert source_entry({**base, "c2": entry("cdc", stream_source=True)}, "pg", stream=True) == "c2", "the mark decides, not the profile"
    stream_refused = {
        "several cdc sources, none marked, one in profile cdc": base,
        "several cdc sources, none marked, none in profile cdc": {**base, "c1": entry("cdc")},
        "several cdc sources, two marked": {**base, "c1": entry("cdc", stream_source=True), "c2": entry("cdc", stream_source=True)},
    }
    for case, stand in stream_refused.items():
        try:
            source_entry(stand, "pg", stream=True)
        except AxisError:
            continue
        raise AssertionError(f"{case}: a stream source was picked")
    print("cycle_matrix self-test: ok")


def main(argv: list[str]) -> int:
    """Check or write from the axes on stdin, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
            return 0
        if argv not in ([], ["--write"]):
            print(__doc__, file=sys.stderr)
            return 2
        axes = json.load(sys.stdin)
        if argv == ["--write"]:
            write(ROOT, axes)
        bad = stale(ROOT, axes)
        if bad:
            print("\n".join(bad), file=sys.stderr)
            print("the committed files are not the generator's output: RIVET_CYCLE_MATRIX_WRITE=1 cargo test --test offline_suite cycle_matrix", file=sys.stderr)
            return 1
        print(json.dumps(counts(ROOT, axes), sort_keys=True))
    except AxisError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
