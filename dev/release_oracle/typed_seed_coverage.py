"""The coverage of the retired hand copies of `rivet_type_matrix` (at BASE) against the generated seeds: native types and distinct values per engine."""

from __future__ import annotations

import re
import subprocess
import sys
from decimal import Decimal

from . import property_no_silent_null as psn
from . import typed_seed

BASE = "8f5530235"
ORACLE_LONG = ("oracle", "NUMBER(19)", "NUMBER(19,0)")
SAME_TYPE = {(engine, hand): row for engine, hand, row in (ORACLE_LONG,)}
ABSENT = {(engine, "type", hand): f"the ledger row {row} is the same catalog type (precision 19, scale 0); the seed holds every hand value of it" for engine, hand, row in (ORACLE_LONG,)}
CONSTRAINT = re.compile(r"\s+(?:NOT\s+NULL|NULL|PRIMARY\s+KEY|CHECK\b|DEFAULT\b|CONSTRAINT\b|UNIQUE\b|REFERENCES\b|COLLATE\b|CHARACTER\s+SET\b).*$", re.I | re.S)
TYPED = re.compile(r"(?:DATE|TIME|TIMESTAMP|TIMESTAMPTZ)\s+('(?:[^']|'')*')$|([+-]?[0-9.]+(?:[eE][+-]?\d+)?)::\w+$", re.I)
INSTANT = re.compile(r"(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d(?:\.\d+)?)\s*(Z|[+-]\d\d(?::?\d\d)?)?")


def git(*args: str) -> str:
    """The stdout of one git command in the repo."""
    return subprocess.run(["git", *args], cwd=psn.ROOT, capture_output=True, text=True, check=True).stdout


def hand_copies() -> dict[str, list[str]]:
    """Each engine's .sql files at BASE that define the table, found by the typed-seed DEFINER."""
    out: dict[str, list[str]] = {e: [] for e in typed_seed.ENGINES}
    for path in git("ls-tree", "-r", "--name-only", BASE).split():
        if path.endswith(".sql") and typed_seed.DEFINER.search(git("show", f"{BASE}:{path}")):
            for e in (e for e in typed_seed.ENGINES if e in path):
                out[e].append(path)
    return out


def statements(text: str) -> list[str]:
    """The statements of one SQL file, cut at each `;` or `GO` line outside quotes, `--` comments dropped."""
    out, cur, quote = [], "", False
    for line in text.splitlines(keepends=True):
        if not quote and line.strip().upper() == "GO":
            out.append(cur)
            cur = ""
            continue
        i = 0
        while i < len(line):
            ch = line[i]
            if not quote and line.startswith("--", i):
                cur += "\n"
                break
            quote ^= ch == "'"
            if ch == ";" and not quote:
                out.append(cur)
                cur = ""
            else:
                cur += ch
            i += 1
    return [s.strip() for s in [*out, cur] if s.strip()]


def split_top(body: str) -> list[str]:
    """The items of a comma list, cut at each comma outside quotes, parentheses and brackets."""
    out, cur, depth, quote = [], "", 0, False
    for ch in body:
        quote ^= ch == "'"
        depth += (ch in "([") - (ch in ")]") if not quote else 0
        if ch == "," and depth == 0 and not quote:
            out.append(cur.strip())
            cur = ""
        else:
            cur += ch
    return [*out, cur.strip()]


def norm_type(t: str) -> str:
    """A native type spelled one way: upper case, single spaces, no space inside parentheses, no NULL clause."""
    t = re.sub(r"\s+", " ", CONSTRAINT.sub("", " " + t.strip()).strip()).upper()
    return re.sub(r"\s*,\s*", ",", re.sub(r"\(\s*", "(", re.sub(r"\s*\)", ")", t)))


def columns(text: str) -> list[tuple[str, list[str]]]:
    """Each column of every typed-matrix table one hand file creates, as its native type and the literals its INSERTs write."""
    out: list[tuple[str, list[str]]] = []
    for s in statements(text):
        if (m := re.match(r"CREATE\s+TABLE\s+[\w.\[\]\"`]*rivet_type_matrix\w*\W*\((.*)\)[^)]*$", s, re.I | re.S)):
            defs = [d.split(None, 1) for d in split_top(m.group(1)) if not re.match(r"(PRIMARY|CONSTRAINT|UNIQUE|CHECK|INDEX|KEY)\b", d, re.I)]
            table = [(norm_type(d[1]), []) for d in defs if len(d) == 2]
        elif (m := re.match(r"INSERT\s+INTO\s+[\w.\[\]\"`]*rivet_type_matrix\w*(?:\s*\([^)]*\))?\s*VALUES\s*(.*)$", s, re.I | re.S)):
            for row in tuples(m.group(1)):
                for (_, lits), lit in zip(table, split_top(row)):
                    lits.append(lit)
            out += [c for c in table if c not in out]
    return out


def tuples(values: str) -> list[str]:
    """The bodies of the top-level parenthesised tuples of a VALUES list."""
    out, depth, quote, cur = [], 0, False, ""
    for ch in values:
        quote ^= ch == "'"
        if not quote and ch == "(":
            depth += 1
            if depth == 1:
                continue
        if not quote and ch == ")":
            depth -= 1
            if depth == 0:
                out.append(cur)
                cur = ""
                continue
        if depth:
            cur += ch
    return out


def value_key(engine: str, lit: str) -> str | None:
    """The value a literal stands for, one spelling per value (an instant with its offset spelled +HH:MM); None for NULL."""
    lit = lit.strip()
    if (m := TYPED.fullmatch(lit)):
        lit = m.group(1) or m.group(2)
    v = ... if psn._SPATIAL_LIT.fullmatch(lit) else psn.parse_lit(engine, lit)
    if v is None:
        return None
    if isinstance(v, bool):
        return f"bool:{v}"
    if isinstance(v, Decimal):
        return f"num:{v.normalize()}"
    if isinstance(v, (bytes, bytearray)):
        return f"hex:{bytes(v).hex()}"
    if isinstance(v, str):
        if (t := INSTANT.fullmatch(v.strip())):
            off = (t.group(3) or "").replace("Z", "+00:00")
            off = off if len(off) != 3 else off + ":00"
            return f"instant:{t.group(1)} {t.group(2)}{off[:3] + ':' + off[-2:] if len(off) == 5 else off}"
        return f"text:{v}" if len(v) <= 80 else f"text:{v[:1]}*{len(v)}"
    return "expr:" + re.sub(r"\s+", " ", re.sub(r"\s*([(),])\s*", r"\1", lit)).upper()


def hand(paths: list[str]) -> list[tuple[str, list[str]]]:
    """Every column of the hand copies of one engine: native type and literals."""
    return [c for p in paths for c in columns(git("show", f"{BASE}:{p}"))]


def pairs(engine: str, cols: list[tuple[str, list[str]]]) -> set[tuple[str, str]]:
    """The (native type, value key) of every non-NULL literal of `cols`."""
    return {(t, k) for t, lits in cols for lit in lits if (k := value_key(engine, lit))}


def generated(engine: str) -> list[tuple[str, list[str]]]:
    """Every column of the generated seed of one engine: native type and literals."""
    return [(norm_type(c.native), list(c.lits)) for c in typed_seed.all_columns(engine)]


def lost(engine: str, old: list[tuple[str, list[str]]], new: list[tuple[str, list[str]]]) -> tuple[list[str], list[tuple[str, str]]]:
    """The native types and the (native type, value) pairs of `old` that `new` does not hold."""
    same = [(SAME_TYPE.get((engine, t), t), lits) for t, lits in old]
    return sorted({t for t, _ in old} - {t for t, _ in new}), sorted(pairs(engine, same) - pairs(engine, new))


def report() -> tuple[list[str], list[str]]:
    """The table rows (engine, old, kept) and the list of what the generated seed still lacks."""
    rows, missing = [], []
    for engine, paths in hand_copies().items():
        cols = hand(paths)
        old_types, old_vals = {t for t, _ in cols}, pairs(engine, cols)
        lost_t, lost_v = lost(engine, cols, generated(engine))
        rows.append(f"| {engine} | {len(old_types)} | {len(old_types) - len(lost_t)} | {len(old_vals)} | {len(old_vals) - len(lost_v)} |")
        missing += [f"{engine} type {t}: {ABSENT.get((engine, 'type', t), 'UNEXPLAINED')}" for t in lost_t]
        missing += [f"{engine} value {t} {v!r}: {ABSENT.get((engine, 'value', t, v), 'UNEXPLAINED')}" for t, v in lost_v]
    return rows, missing


def self_test() -> None:
    """A value moved to a column of another declared type is lost, even when the engine still holds it."""
    hand_cols = [("DATETIME2", ["'2000-01-01T00:00:00'"]), ("DATETIME2(6)", ["'2026-01-15 13:45:30.123456'"])]
    moved = [("DATETIME2", ["'2026-06-23 10:00:00.1234567'"]), ("DATETIME2(6)", ["'2026-01-15 13:45:30.123456'", "'2000-01-01 00:00:00'"])]
    assert lost("mssql", hand_cols, moved) == ([], [("DATETIME2", "instant:2000-01-01 00:00:00")]), lost("mssql", hand_cols, moved)
    kept = [("DATETIME2", ["'2000-01-01 00:00:00'"]), ("DATETIME2(6)", ["'2026-01-15T13:45:30.123456'"])]
    assert lost("mssql", hand_cols, kept) == ([], []), lost("mssql", hand_cols, kept)
    tz = [("DATETIMEOFFSET", ["'2000-01-01 00:00:00.000000 -08:00'"])]
    assert lost("oracle", [("NUMBER(19)", ["42"])], [("NUMBER(19,0)", ["42"])]) == (["NUMBER(19)"], []), "a value under a type of the same catalog type is kept"
    assert lost("mssql", tz, [("DATETIMEOFFSET(6)", tz[0][1])]) == (["DATETIMEOFFSET"], [("DATETIMEOFFSET", "instant:2000-01-01 00:00:00.000000-08:00")])


def main() -> int:
    """Print the coverage table and every absent type or value with its reason; exit 1 when one has no reason."""
    rows, missing = report()
    print("| engine | hand types | types kept | hand values | values kept |\n|---|---|---|---|---|")
    print("\n".join(rows))
    for m in missing:
        print(f"- {m}")
    return 1 if any(m.endswith("UNEXPLAINED") for m in missing) else 0


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        print("typed_seed_coverage self-test: ok")
        sys.exit(0)
    sys.exit(main())
