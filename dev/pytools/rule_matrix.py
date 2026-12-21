"""A refusal-rule matrix and its cells, generated from the rule enum the product refuses by (ADR-0043 H11).

A row is one variant of a refusal-rule enum (`ConfigRule` for docs/config-validation-matrix.yaml); a column is one property of a
rule: its wrong forms are refused with that variant and its code, and its legit forms load. The forms live beside the enum
(`ConfigRule::forms`). Every cell is one generated `#[test]` that calls the property's one body with the row's variant.

The rows come from the compiled product on stdin (tests/offline/rule_matrix_guard.rs builds them from `ConfigRule::ALL`);
the Rust variant names come from the enum's own `id` table.

    <rules JSON> | python3 -m dev.pytools.rule_matrix            # the matrix and the cells equal the output; the counts as JSON
    <rules JSON> | python3 -m dev.pytools.rule_matrix --write    # rewrite both
    python3 -m dev.pytools.rule_matrix --self-test
    RIVET_RULE_MATRIX_WRITE=1 cargo test --test offline_suite rule_matrix   # the guard pipes the rules and writes
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import generated_regions  # noqa: E402
from dev.pytools.cycle_matrix import AxisError, call, first_difference, named, variants  # noqa: E402

BEGIN = generated_regions.RULE
COLUMNS = (("refused_by_its_rule", "is_refused_by_its_rule"), ("legit_form_loads", "legit_form_loads"))


class RuleMatrix(NamedTuple):
    """One rule enum's matrix: the file it is written to, the enum's `id` table and the file its cells are generated into."""

    matrix: str
    table: tuple[str, str]
    cells: str
    header: str


CONFIG_HEADER = """\
# Config-validation matrix: every refusal rule of config load, one row per `ConfigRule` variant.
# GENERATED, do not edit: `RIVET_RULE_MATRIX_WRITE=1 cargo test --test offline_suite rule_matrix`
# (dev/pytools/rule_matrix.py over `ConfigRule::ALL`).
#
# Row = one `ConfigRule` variant (crates/rivet-config/src/config/rule.rs), with the code its refusal
# carries. `refused_by_its_rule`: every wrong form of `ConfigRule::forms` is refused at config load
# with that variant and that code. `legit_form_loads`: every legit form loads. Each cell calls one
# body in crates/rivet-config/src/config/tests/rules.rs; a cell asserts the variant, never the text.

"""

MATRICES = {
    "ConfigRule": RuleMatrix(
        matrix="docs/config-validation-matrix.yaml",
        table=("crates/rivet-config/src/config/rule.rs", "pub const fn id"),
        cells=generated_regions.RULE_FILE,
        header=CONFIG_HEADER,
    ),
}


def rows(root: Path, spec: RuleMatrix, rules: dict) -> list[dict]:
    """Every row: its id, its code, the variant it names and its cells as `(column, test, body)`."""
    ids = [r["id"] for r in rules["rules"]]
    if len(set(ids)) != len(ids):
        raise AxisError(f"{rules['enum']}: a row id is named twice: {sorted(i for i in ids if ids.count(i) > 1)}")
    out = []
    for (rid, variant), rule in zip(named(ids, variants(root, spec.table), "rules"), rules["rules"]):
        out.append(
            {
                "id": rid,
                "code": rule["code"],
                "variant": f"{rules['enum']}::{variant}",
                "cells": [(column, f"{rid}_{suffix}", column) for column, suffix in COLUMNS],
            }
        )
    return out


def matrix_text(spec: RuleMatrix, made: list[dict]) -> str:
    """The matrix file the rows make."""
    out = [spec.header, f"engines: [{', '.join(c for c, _ in COLUMNS)}]\n", "\nscenarios:\n"]
    for row in made:
        out.append(f"  - id: {row['id']}\n    code: {row['code']}\n")
        out.extend(f"    {column}: {{ test: {test} }}\n" for column, test, _ in row["cells"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def region_text(made: list[dict]) -> str:
    """The generated cells, one `#[test]` per row and column, as rustfmt writes them."""
    return "\n".join(f"#[test]\nfn {test}() {{\n{call(body, [row['variant']])}\n}}\n" for row in made for _, test, body in row["cells"])


def wanted(root: Path, spec: RuleMatrix, rules: dict) -> dict[str, str]:
    """The matrix text and the cell file's text the rules make."""
    made = rows(root, spec, rules)
    cells = (root / spec.cells).read_text()
    if len(generated_regions.of(cells, BEGIN)) > 1:
        raise AxisError(f"{spec.cells}: a second `{BEGIN}` region")
    try:
        text = generated_regions.with_regions(cells, BEGIN, region_text(made))
    except ValueError as e:
        raise AxisError(str(e)) from e
    return {spec.matrix: matrix_text(spec, made), spec.cells: text}


def owned(root: Path) -> dict[str, set[Path]]:
    """The files each generator writes its regions into."""
    return {
        BEGIN: {root / s.cells for s in MATRICES.values()},
        generated_regions.CYCLE: {root / generated_regions.CYCLE_FILE},
        generated_regions.FAIL_LOUD: {root / generated_regions.FAIL_LOUD_FILE},
        generated_regions.CONTRACT: set(generated_regions.rust_files(root)),
    }


def stale(root: Path, spec: RuleMatrix, rules: dict) -> list[str]:
    """The first difference of each file whose committed text is not the generator's output, and every rule region no generator owns."""
    differ = [first_difference(rel, (root / rel).read_text(), text) for rel, text in wanted(root, spec, rules).items() if (root / rel).read_text() != text]
    return differ + [m for m in generated_regions.foreign(root, owned(root)) if BEGIN in m]


def write(root: Path, spec: RuleMatrix, rules: dict) -> None:
    """Rewrite the matrix and the cells to the generator's output."""
    for rel, text in wanted(root, spec, rules).items():
        if (root / rel).read_text() != text:
            (root / rel).write_text(text)


def spec_of(rules: dict) -> RuleMatrix:
    """The matrix of the enum the rules name; an enum with no matrix is an error."""
    if rules.get("enum") not in MATRICES:
        raise AxisError(f"no rule matrix for enum {rules.get('enum')!r}; known: {sorted(MATRICES)}")
    return MATRICES[rules["enum"]]


FIXTURE_RULES = {"enum": "ConfigRule", "rules": [{"id": "gzip_level_above_9", "code": "RIVET_CONFIG_VALUE_OUT_OF_RANGE"}, {"id": "cdc_rollover_zero", "code": "RIVET_CONFIG_CDC_ROLLOVER_INVALID"}]}
FIXTURE_RS = "use crate::config::ConfigRule;\n\n/// A body.\nfn refused_by_its_rule(rule: ConfigRule) {}\n"


def fixture(root: Path) -> RuleMatrix:
    """A tree at `root` with a two-variant `id` table, an empty matrix and a cell file without a region."""
    spec = MATRICES["ConfigRule"]
    (root / spec.table[0]).parent.mkdir(parents=True)
    (root / spec.table[0]).write_text(
        '    pub const fn id(self) -> &\'static str {\n        match self {\n            Self::GzipLevelAbove9 => "gzip_level_above_9",\n'
        '            Self::CdcRolloverZero => "cdc_rollover_zero",\n        }\n    }\n'
    )
    (root / spec.cells).parent.mkdir(parents=True, exist_ok=True)
    (root / spec.cells).write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / spec.matrix).write_text("scenarios: []\n")
    return spec


def self_test() -> None:
    """The generator over a fixture: what it writes, each stale file it names, and each row source it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        spec = fixture(root)
        assert [s.split(":")[0] for s in stale(root, spec, FIXTURE_RULES)] == [spec.matrix, spec.cells], stale(root, spec, FIXTURE_RULES)
        write(root, spec, FIXTURE_RULES)
        assert stale(root, spec, FIXTURE_RULES) == [], stale(root, spec, FIXTURE_RULES)
        matrix = (root / spec.matrix).read_text()
        row = "  - id: gzip_level_above_9\n    code: RIVET_CONFIG_VALUE_OUT_OF_RANGE\n    refused_by_its_rule: { test: gzip_level_above_9_is_refused_by_its_rule }\n"
        assert row + "    legit_form_loads: { test: gzip_level_above_9_legit_form_loads }\n\n" in matrix, matrix
        text = (root / spec.cells).read_text()
        assert text.startswith(FIXTURE_RS), text
        assert "#[test]\nfn cdc_rollover_zero_legit_form_loads() {\n    legit_form_loads(ConfigRule::CdcRolloverZero)\n}\n" in text, text
        (root / spec.cells).write_text(text.replace("#[test]\nfn cdc_rollover_zero_legit_form_loads() {\n    legit_form_loads(ConfigRule::CdcRolloverZero)\n}\n", ""))
        gone = stale(root, spec, FIXTURE_RULES)
        assert len(gone) == 1 and gone[0].startswith(f"{spec.cells}:"), "a deleted cell leaves the cell file stale"
        write(root, spec, FIXTURE_RULES)
        (root / spec.matrix).write_text(matrix.replace("RIVET_CONFIG_VALUE_OUT_OF_RANGE", "RIVET_CONFIG_YAML_INVALID"))
        assert stale(root, spec, FIXTURE_RULES)[0].startswith(f"{spec.matrix}:"), "a hand edit of the matrix is stale"
        write(root, spec, FIXTURE_RULES)
        grown = {"enum": "ConfigRule", "rules": [*FIXTURE_RULES["rules"], {"id": "a_new_rule", "code": "RIVET_CONFIG_YAML_INVALID"}]}
        try:
            rows(root, spec, grown)
        except AxisError:
            pass
        else:
            raise AssertionError("a rule with no arm in the id table was generated")
        extra = root / "tests/other.rs"
        extra.parent.mkdir(parents=True, exist_ok=True)
        extra.write_text(f"{BEGIN}\nfn hand() {{}}\n{generated_regions.CLOSE}\n")
        assert any(s.startswith("tests/other.rs") for s in stale(root, spec, FIXTURE_RULES)), "a rule region in another file is stale"
        extra.unlink()
    twice = {"enum": "ConfigRule", "rules": [FIXTURE_RULES["rules"][0], FIXTURE_RULES["rules"][0]]}
    for case, rules in {"a row named twice": twice, "an enum with no matrix": dict(FIXTURE_RULES, enum="CdcRule")}.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp))
            try:
                rows(Path(tmp), spec_of(rules), rules)
            except AxisError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    print("rule_matrix self-test: ok")


def main(argv: list[str]) -> int:
    """Check or write from the rules on stdin, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
            return 0
        if argv not in ([], ["--write"]):
            print(__doc__, file=sys.stderr)
            return 2
        rules = json.load(sys.stdin)
        spec = spec_of(rules)
        if argv == ["--write"]:
            write(ROOT, spec, rules)
        bad = stale(ROOT, spec, rules)
        if bad:
            print("\n".join(bad), file=sys.stderr)
            print("the committed files are not the generator's output: RIVET_RULE_MATRIX_WRITE=1 cargo test --test offline_suite rule_matrix", file=sys.stderr)
            return 1
        print(json.dumps({"rows": len(rules["rules"]), "cells": len(rules["rules"]) * len(COLUMNS)}, sort_keys=True))
    except AxisError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
