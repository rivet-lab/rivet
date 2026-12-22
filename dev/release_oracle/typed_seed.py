"""The typed seed `rivet_type_matrix` of each SQL engine, generated from docs/type-capability-matrix.yaml (ADR-0043 H12)."""

from __future__ import annotations

import dataclasses
import difflib
import json
import re
import sys
from pathlib import Path

from . import property_no_silent_null as psn

ROOT = psn.ROOT
DIALECTS = {e: v["seed"] for e, v in psn.read_yaml(psn.LEDGER)["engines"].items() if "seed" in v}
ENGINES = tuple(DIALECTS)
TABLE = "rivet_type_matrix"
NULL_COLUMN = "c_all_null"
LONG_TEXT = 4000
OUT_DIR = ROOT / "seeds" / "generated"
_NAME = r"[\[\"`]?\w+[\]\"`]?"
DEFINER = re.compile(
    rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:GLOBAL|LOCAL)\s+)?(?:TEMP(?:ORARY)?\s+|UNLOGGED\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:{_NAME}\.){{0,2}}[\[\"`]?rivet_type_matrix\w*"
    rf"|\bSELECT\b(?:(?!;|\bFROM\b)[\s\S])*?\bINTO\s+(?:TEMP(?:ORARY)?\s+|UNLOGGED\s+)?(?:TABLE\s+)?(?:{_NAME}\.){{0,2}}[\[\"`#]?rivet_type_matrix\w*",
    re.I,
)
SEARCH = ("dev", "tests", "seeds", "docs", "examples", ".github", "src", "crates")
SUFFIXES = (".sql", ".py", ".rs", ".yaml", ".yml", ".md", ".json", ".sh", ".toml")
SQLPLUS_LINE = 2499
ORACLE_VERBS = frozenset({"ALTER", "CALL", "COMMENT", "CREATE", "DELETE", "DROP", "GRANT", "INSERT", "MERGE", "TRUNCATE", "UPDATE"})
HAND_SPELLINGS = (
    "CREATE TABLE rivet_type_matrix (",
    "CREATE TABLE IF NOT EXISTS public.rivet_type_matrix_full (",
    "CREATE TABLE [dbo].[rivet_type_matrix] (",
    "CREATE UNLOGGED TABLE rivet_type_matrix (",
    "CREATE TEMPORARY TABLE rivet_type_matrix (",
    "CREATE TEMP TABLE rivet_type_matrix (",
    "CREATE GLOBAL TEMPORARY TABLE rivet_type_matrix (",
    "CREATE OR REPLACE TABLE rivet_type_matrix (",
    "create table rivet.dbo.rivet_type_matrix (",
    "CREATE TABLE [rivet].[dbo].[rivet_type_matrix] (",
    "SELECT * INTO rivet_type_matrix FROM src",
    "SELECT id, c INTO dbo.rivet_type_matrix FROM src",
    "SELECT * INTO TEMP rivet_type_matrix FROM src",
)


def column_name(native: str, taken: set[str]) -> str:
    """The readable seed column of a ledger row: `c_` and the words and numbers of its native type, deduplicated in ledger order."""
    text = re.sub(r"'(?:[^']|'')*'", "", native).replace("[]", " array ")
    words = [w.lower() for w in re.findall(r"-?\d+|[A-Za-z]\w*", text) if w.upper() != "NULL"]
    base = "c_" + "_".join(w.replace("-", "m") for w in words)
    name, n = base, 1
    while name in taken:
        n += 1
        name = f"{base}_{n}"
    taken.add(name)
    return name


def seed_columns(engine: str) -> list[psn.Col]:
    """The ledger's seed columns of one engine, named by column_name and placed in `rivet_type_matrix` (or its numbered twin)."""
    rows = psn.ledger_rows(engine)
    cols = psn.columns(engine)
    if len(cols) != len(rows):
        raise ValueError(f"{engine}: {len(rows)} ledger rows but {len(cols)} seed columns; a row without a column is refused")
    taken: set[str] = set()
    return [dataclasses.replace(c, name=column_name(c.native, taken), table=c.table.replace(psn.TABLE, TABLE, 1)) for c in cols]


def column_of(engine: str, native: str) -> str:
    """The seed column that holds the ledger row of native type `native`."""
    found = [c.name for c in seed_columns(engine) if c.native == native]
    if len(found) != 1:
        raise KeyError(f"{engine}: the ledger has {len(found)} rows of native type {native!r}")
    return found[0]


def out_path(engine: str) -> Path:
    """The committed generated seed of one engine."""
    return OUT_DIR / f"{engine}.sql"


def extra_columns(engine: str) -> list[psn.Col]:
    """The generator's own cases beside the ledger rows: one column of the dialect's `null_column` type that every row leaves NULL."""
    native = DIALECTS[engine].get("null_column")
    return [psn.Col(NULL_COLUMN, native, "", psn.family(native, "", engine), (), table=TABLE)] if native else []


def all_columns(engine: str) -> list[psn.Col]:
    """Every column of one engine's generated seed: the ledger rows, then the generator's own cases."""
    return seed_columns(engine) + extra_columns(engine)


def tables(engine: str) -> dict[str, int]:
    """Each generated table of one engine and the row count its INSERTs write."""
    cols = all_columns(engine)
    return {t: psn.seed_sql(engine, [c for c in cols if c.table == t], t)[1] for t in dict.fromkeys(c.table for c in cols)}


def statement_text(engine: str, stmt: str) -> str:
    """One generated statement as its file text: an INSERT without its column list, a CREATE TABLE one column per line, a zero date or ALTER TABLE between the dialect's `lax` pair."""
    stmt = re.sub(r"^(INSERT INTO \w+) \([^)]*\) VALUES", r"\1 VALUES", stmt)
    if stmt.startswith("CREATE TABLE "):
        head, _, body = stmt.partition(" (")
        stmt = head + " (\n    " + ",\n    ".join(split_defs(body[:-1])) + "\n)"
    lax = DIALECTS[engine].get("lax")
    if lax and (psn.ZERO_DATE_LIT.search(stmt) or psn.ALTER_TABLE.search(stmt)):
        return f"{lax[0]}; {stmt}; {lax[1]};"
    return stmt + ";"


def probe_files(engine: str) -> list[Path]:
    """The dialect's probe scripts, loaded beside the generated seed."""
    return [ROOT / p["file"] for p in DIALECTS[engine].get("probes", [])]


def export_tables(engine: str) -> list[str]:
    """Every table the release gate exports and grades for one engine: each generated table, then each probe's tables."""
    return [*tables(engine), *(t for p in DIALECTS[engine].get("probes", []) for t in p["tables"])]


def batch_end(engine: str) -> str:
    """The line the dialect needs after the seed before another script's statements follow (empty when none)."""
    end = DIALECTS[engine].get("batch_end", "")
    return end + "\n" if end else ""


def split_defs(body: str) -> list[str]:
    """The column definitions of a CREATE TABLE body, cut at each top-level comma outside quotes and parentheses."""
    out, cur, depth, quote = [], "", 0, False
    for ch in body:
        quote ^= ch == "'"
        depth += (ch == "(") - (ch == ")") if not quote else 0
        if ch == "," and depth == 0 and not quote:
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
    return [*out, cur.strip()]


def generate(engine: str) -> str:
    """The native SQL of one engine's seed: the dialect's prelude, the setup DDL, then per table a DROP, CREATE, INSERTs and the dialect's stats statements."""
    d, cols = DIALECTS[engine], all_columns(engine)
    lines = ["-- Generated by dev/release_oracle/typed_seed.py from docs/type-capability-matrix.yaml; do not edit."]
    lines += [s.rstrip().rstrip(";") + ";" for s in [*filter(None, [d.get("charset")]), *d.get("prelude", []), *psn.ledger_setup(engine)]]
    for table in dict.fromkeys(c.table for c in cols):
        stmts, _ = psn.seed_sql(engine, [c for c in cols if c.table == table], table)
        lines += [statement_text(engine, s) for s in stmts]
        lines += [s.format(table=table, TABLE=table.upper()) + ";" for s in d.get("stats", [])]
    return "\n".join(lines) + "\n"


def long_text(engine: str, lit: str) -> bool:
    """Whether a seed literal stands for a text longer than LONG_TEXT characters."""
    v = psn.parse_lit(engine, lit) if not psn._SPATIAL_LIT.fullmatch(lit.strip()) else None
    return isinstance(v, str) and len(v) > LONG_TEXT


def coverage_problems(engine: str, cols: list[psn.Col], text: str) -> list[str]:
    """The cases a seed must hold whatever the ledger says: an all-NULL column, a long text and, when the dialect names one, its charset statement first."""
    out = []
    if not any(all(x.strip().upper() == "NULL" for x in c.lits) for c in cols):
        out.append(f"{engine}: the seed has no all-NULL column (the dialect's null_column in docs/type-capability-matrix.yaml)")
    if not any(long_text(engine, x) for c in cols for x in c.lits):
        out.append(f"{engine}: the seed has no text value longer than {LONG_TEXT} characters (a long-text edge in docs/type-capability-matrix.yaml)")
    charset = DIALECTS[engine].get("charset")
    if charset and text.splitlines()[1:2] != [charset + ";"]:
        out.append(f"{engine}: the seed does not open with `{charset};`, so the client reads its non-ASCII literals in its default charset")
    return out


def ledger_columns(text: str) -> set[str]:
    """The seed column names a generated file declares in its CREATE TABLE statements."""
    return set(re.findall(r"^    (c_\w+) ", text, re.M))


def definers() -> list[str]:
    """The repo files that define `rivet_type_matrix` (or a table named after it), found by grep."""
    found = []
    for d in SEARCH:
        for path in sorted((ROOT / d).rglob("*")):
            if path.is_file() and path.suffix in SUFFIXES and path.resolve() != Path(__file__).resolve():
                if DEFINER.search(path.read_text(errors="replace")):
                    found.append(str(path.relative_to(ROOT)))
    return found


def check() -> list[str]:
    """Every problem: a committed seed that differs from the generator, a ledger row with no column, a file that defines the table by hand."""
    problems = []
    generated = {str(out_path(e).relative_to(ROOT)) for e in ENGINES}
    for engine in ENGINES:
        path = out_path(engine)
        try:
            want = generate(engine)
        except ValueError as e:
            problems.append(f"{path.relative_to(ROOT)} cannot be generated from the ledger: {e}")
            continue
        have = path.read_text() if path.exists() else ""
        if have != want:
            expected = {c.name for c in seed_columns(engine)}
            missing = sorted(expected - ledger_columns(have)) if have else ["<file missing>"]
            diff = list(difflib.unified_diff(have.splitlines(), want.splitlines(), lineterm="", n=0))[:6]
            problems.append(f"{path.relative_to(ROOT)} differs from the generator output (ledger rows without a column: {missing or 'none'}); first lines: {json.dumps(diff)}")
        problems += coverage_problems(engine, all_columns(engine), have)
    for path in definers():
        if path not in generated:
            problems.append(
                f"{path} defines rivet_type_matrix by hand; the table is generated into seeds/generated/<engine>.sql "
                "from docs/type-capability-matrix.yaml (ADR-0043 H12): delete the copy and load the generated seed "
                "(python3 -m dev.release_oracle.typed_seed --load <engine>)"
            )
    return problems


def load(engine: str, url: str) -> int:
    """Run one engine's committed generated seed on the server behind `url` and read back each table's row count; 0 when every count holds."""
    from . import engines

    p = engines.sql(engine, url, out_path(engine).read_text())
    if not p.ok:
        print(f"{engine}: the generated seed was refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
        return 1
    bad = 0
    for table, want in tables(engine).items():
        got = engines.rows(engine, url, table)
        print(f"{engine}: {table} holds {got} rows, the seed writes {want}")
        bad += got != want
    return 1 if bad else 0


def oracle_statement_problems(text: str) -> list[str]:
    """Each statement the Oracle loader (`engines.split_statements`, one python-oracledb execute each) would send that does not open with a plain SQL verb."""
    from . import engines

    return [f"oracle: the loader would send {s[:80]!r}, which is not a plain SQL statement (ORA-00900)" for s in engines.split_statements(text) if s.split()[0].upper() not in ORACLE_VERBS]


def stand_url(engine: str) -> str:
    """The URL of the stand's primary batch source of `engine`, read from dev/stand/stand.json."""
    from dev.pytools import registry

    urls = [e["url"] for e in registry.stand_entries().values() if e.get("primary_source") and e["subject"].get("engine") == engine]
    if len(urls) != 1:
        raise SystemExit(f"dev/stand/stand.json has {len(urls)} primary sources of engine {engine!r}")
    return urls[0]


SPLIT_CASES = [
    ("quoted identifier with --", 'CREATE TABLE "a--b" (x INT); X', ['CREATE TABLE "a--b" (x INT)', "X"]),
    ("quoted identifier with ;", 'CREATE TABLE "a;b" (x INT); X', ['CREATE TABLE "a;b" (x INT)', "X"]),
    ("quoted identifier with '", 'CREATE TABLE "it\'s" (x INT); X', ['CREATE TABLE "it\'s" (x INT)', "X"]),
    ("q[] literal with '", "INSERT INTO t VALUES (q'[it's; fine]'); X", ["INSERT INTO t VALUES (q'[it's; fine]')", "X"]),
    ("q{} literal with '", "INSERT INTO t VALUES (q'{it's; -- no}'); X", ["INSERT INTO t VALUES (q'{it's; -- no}')", "X"]),
    ("q() literal with '", "INSERT INTO t VALUES (q'(it's; /* no */)'); X", ["INSERT INTO t VALUES (q'(it's; /* no */)')", "X"]),
    ("q<> literal with '", "INSERT INTO t VALUES (Q'<it's; no>'); X", ["INSERT INTO t VALUES (Q'<it's; no>')", "X"]),
    ("qX literal with '", "INSERT INTO t VALUES (q'!it's; no!'); X", ["INSERT INTO t VALUES (q'!it's; no!')", "X"]),
    ("nq literal with '", "INSERT INTO t VALUES (nq'[it's; no]'); X", ["INSERT INTO t VALUES (nq'[it's; no]')", "X"]),
    ("hint kept", "INSERT /*+ APPEND */ INTO t SELECT * FROM s; X", ["INSERT /*+ APPEND */ INTO t SELECT * FROM s", "X"]),
    ("hint with ; kept", "SELECT /*+ a; b */ 1 FROM dual", ["SELECT /*+ a; b */ 1 FROM dual"]),
    ("comment dropped", "-- a; b\nX; /* c; d */ Y", ["X", "Y"]),
    ("literals keep comment marks", "('a--b;c'); ('/* x; */'); ('it''s; -- no')", ["('a--b;c')", "('/* x; */')", "('it''s; -- no')"]),
    ("trailing comment", "X; -- tail; comment", ["X"]),
    ("unterminated literal", "X; 'abc; Y", ["X", "'abc; Y"]),
    ("unterminated q literal", "X; q'[abc; Y", ["X", "q'[abc; Y"]),
    ("q in an identifier", "SELECT seq'a; b' FROM dual", ["SELECT seq'a; b' FROM dual"]),
]


def self_test() -> None:
    """Grade the generator: deterministic output, one readable column per ledger row, sqlplus-sized lines, the coverage rules, Oracle statements the loader can send, and the guard refuses an edit or a hand copy of any spelling."""
    for engine in ENGINES:
        text = generate(engine)
        assert text == generate(engine), f"{engine}: generation is not deterministic"
        names = [c.name for c in seed_columns(engine)]
        assert len(set(names)) == len(names) == len(psn.ledger_rows(engine)), f"{engine}: column names are not one per ledger row"
        assert ledger_columns(text) == set(names) | {c.name for c in extra_columns(engine)}, f"{engine}: the CREATE TABLE does not declare every ledger column"
        assert all(re.fullmatch(r"c_[a-z0-9_]{1,58}", n) for n in names), f"{engine}: a column name is not a short lowercase identifier"
        assert max(map(len, text.splitlines())) <= SQLPLUS_LINE, f"{engine}: a line exceeds sqlplus's {SQLPLUS_LINE} characters"
    assert column_name("NUMERIC(10,2)[]", set()) == "c_numeric_10_2_array"
    assert column_name("NUMBER(10,-3)", set()) == "c_number_10_m3"
    assert column_name("TIMESTAMP(6) NULL", set()) == "c_timestamp_6"
    assert column_name("ENUM('a','b')", {"c_enum"}) == "c_enum_2"
    text = generate("postgres")
    edited = text.replace("'hello'", "'hellx'", 1)
    assert edited != text, "the self-test needs a literal to edit"
    assert edited != generate("postgres"), "an edited value must differ from the generator output"
    first = seed_columns("postgres")[0].name
    assert first in ledger_columns(text) and first not in ledger_columns(text.replace(f"    {first} ", "    x_renamed ", 1)), "a missing column must show as a missing ledger row"
    for hand in HAND_SPELLINGS:
        assert DEFINER.search(hand), f"the guard misses a hand copy spelled {hand!r}"
    for reader in ("SELECT * FROM rivet_type_matrix", "INSERT INTO rivet_type_matrix VALUES (1)", "SELECT COUNT(*) INTO n FROM rivet_type_matrix", "INSERT INTO rivet_type_matrix SELECT * FROM t"):
        assert not DEFINER.search(reader), f"a reader or writer is not a definer: {reader!r}"
    assert {"src", "crates"} <= set(SEARCH), "the guard does not search src/ and crates/"
    for engine in ENGINES:
        cols, text = all_columns(engine), generate(engine)
        assert not coverage_problems(engine, cols, text), f"{engine}: {coverage_problems(engine, cols, text)}"
        assert any("all-NULL" in p for p in coverage_problems(engine, [c for c in cols if c.name != NULL_COLUMN], text)), f"{engine}: a seed without its all-NULL column passes"
        short = [dataclasses.replace(c, lits=tuple(x for x in c.lits if not long_text(engine, x))) for c in cols]
        assert any("longer than" in p for p in coverage_problems(engine, short, text)), f"{engine}: a seed without a long text passes"
        if charset := DIALECTS[engine].get("charset"):
            assert text.splitlines()[1] == charset + ";", f"{engine}: the seed does not open with its charset"
            assert any("does not open" in p for p in coverage_problems(engine, cols, text.replace(charset + ";\n", "", 1))), f"{engine}: a seed without its charset passes"
    assert psn.ORACLE_ZONE.strip() in generate("oracle"), "the Oracle seed does not run in the session zone the grader reads it in"
    assert not oracle_statement_problems(generate("oracle")), oracle_statement_problems(generate("oracle"))
    assert oracle_statement_problems("SET DEFINE OFF;\nALTER SESSION SET X = 1;\n"), "a SQL*Plus command passes"
    assert oracle_statement_problems("BEGIN NULL; END;\n/\n"), "a PL/SQL block or a `/` line passes"
    assert not oracle_statement_problems("-- a; b\n/* c; d */ INSERT INTO t VALUES ('--;', 'x/*;*/');\n"), "a comment or a quoted `--` breaks a statement"
    from . import engines

    for name, text, want in SPLIT_CASES:
        got = engines.split_statements(text)
        assert got == want, f"split {name}: {got!r} != {want!r}"
    print("typed_seed self-test ok")


def main(argv: list[str]) -> int:
    """`--self-test`, `--write`, `--load ENGINE [URL]` or `--check`; the exit status is 1 when a check or a load finds a problem."""
    if "--self-test" in argv:
        self_test()
        return 0
    if "--write" in argv:
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        for engine in ENGINES:
            out_path(engine).write_text(generate(engine))
            print(f"wrote {out_path(engine).relative_to(ROOT)}")
        return 0
    if "--load" in argv:
        rest = argv[argv.index("--load") + 1:]
        if not rest or rest[0] not in ENGINES:
            raise SystemExit(f"--load takes one of {', '.join(ENGINES)}")
        return load(rest[0], rest[1] if len(rest) > 1 else stand_url(rest[0]))
    problems = check()
    for p in problems:
        print(p)
    if not problems:
        print(f"typed_seed check ok: {len(ENGINES)} generated seeds, no hand copy of {TABLE}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
