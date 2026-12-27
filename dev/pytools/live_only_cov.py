"""Empirical check of the live-only claim: mutants.toml whole-function
exclusions vs MEASURED offline coverage.

`.cargo/mutants.toml` excludes whole functions, mostly as "live-only" (no
offline test reaches them — the purity gate holds those bodies to glue-only).
That reachability claim was never measured. This tool takes an offline-battery
.lcov (cargo llvm-cov nextest) and classifies every excluded function:

  CONTRADICTED — offline tests DO execute it IN ITS DEFINING FILE and no
                 adjudication explains why the exclusion still stands.
  adjudicated  — executed offline, with the reason pinned below (e.g. a
                 log-only fn excluded as output-identical, not as unreachable;
                 or a binary-dispatch path whose offline executions are the
                 early-exit arms only).
  confirmed    — zero executions: the exclusion is honest.
  no-symbol    — no FNDA record in the defining file: inlined away or renamed.
                 NOT proof of zero coverage (absence is not success).

Matching is FILE-SCOPED: lcov FN/FNDA records live under SF: sections, and the
v0 ident token (?<!digit)<len><name>(?![a-z0-9_]) is summed only inside files
that define `fn <name>(` — the bare-token first cut credited preflight's
excluded `check` with cdc_health.rs's unrelated `fn check` (the same collision
mutants.toml's own `$`-anchor comment documents).
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

if __package__:
    from . import mutants_claims
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import mutants_claims  # type: ignore[no-redef]

# Exclusions that ARE executed offline, each with the reason the exclusion
# still stands. An entry here is a claim someone verified; delete it and the
# tool goes red on that fn, which is exactly the point.
# Each entry is (reason, max_body_line_coverage_pct). The percentage is the
# MEASURED ceiling: an adjudication is a claim about DEPTH ("offline runs reach
# only the early-exit arms"), and entry counts cannot support it. A critic
# measured the first version and found two entries false by their own wording —
# `execute_resolved_plan` runs 66% of its body offline and `prepare_load` 70%,
# both reaching the closing brace and the return construction. Those two are
# gone: one now carries the reason its mutants.toml entry actually gives
# (credential-gated oracle), the other is listed as a candidate for
# UN-excluding rather than excused. Exceed the ceiling and the tool goes red —
# the adjudication is graded, not asserted.
ADJUDICATED: dict[str, tuple[str, int]] = {  # ratchet-pin: live-only-adjudicated (review 2027-02-01) sum
    # Excluded as OUTPUT-IDENTICAL (a log line — `-> ()` changes no value, so
    # the lib suite cannot kill it by construction), NOT as unreachable; its
    # oracle is live (roast_mysql_cdc_warns_on_a_minimal_backlog...). 100% of
    # the body runs offline and that is the POINT, hence the ceiling of 100.
    "warn_positional_once": ("log-only fn, excluded as output-identical; live-oracled", 100),
    # `print_up_to_date` (load/orchestrate.rs) — log-only like warn_positional_once: its
    # `()` stub survives the whole offline battery (4198 tests, measured 2026-10-02), and
    # its text is graded through `up_to_date_line`.
    "print_up_to_date": ("log-only fn, excluded as output-identical; text graded via up_to_date_line", 100),
    # The binary's entry (`main` → `cli::run_binary`): the same measurement, 26 tests.
    "main": ("cli tests spawn the binary; stub fails 26 offline_suite tests", 100),
    "run_binary": ("cli tests spawn the binary; stub fails 26 offline_suite tests", 100),
    # `pg_in_recovery` (rivet-source-pg) is one expression, so its unit test of a server that does
    # not answer counts as the whole body. With the exclusion lifted under `--lib --bins` the
    # `true` mutant is CAUGHT and the `false` one MISSED: only a standby answers `true`.
    "pg_in_recovery": ("a one-expression fn; offline reaches the unanswered probe, the answer needs a standby", 100),
    "run_compacts": ("2026-11-04: Ok(()) stub MISSED under --lib --bins; offline reaches plan_loads' refusal only, the merge is graded by live_cdc_compact", 5),
    "run_cdc_inner": ("2026-11-04: its viable stub is MISSED under --lib --bins; the offline executions are binary-spawning CLI tests against an unreachable source, outside the mutation scope", 85),
    "run_cdc_export": ("2026-11-04: stub MISSED under --lib --bins; the offline executions are binary-spawning CLI tests against an unreachable source, outside the mutation scope", 90),
    "timestamp_micros_column": ("2026-11-25: offline reaches the empty-rows probe of build_column only; the row loop reads a live oracle::Row, graded by the live ltz cells (#1183), measured 2 exec, 79% of body", 79),
    "date_column": ("2026-11-25: offline reaches the empty-rows probe of build_column only; the row loop reads a live oracle::Row, graded by the live ltz cells (#1183), measured 1 exec, 62% of body", 62),
}  # ratchet-pin: end


def live_only_functions() -> list[tuple[str | None, str, str | None, str | None]]:
    """Every whole-function claim of .cargo/mutants.toml as (anchor file, name, return type, owner type), read by the purity gate's reader."""
    got = mutants_claims.claims(ROOT)
    if got["malformed"]:
        raise SystemExit("live-only-cov: malformed exclusions:\n" + "\n".join(got["malformed"]))
    return got["claim"]


def module_chain(rel: str) -> str:
    """The v0 module chain of a source file, counted from its own crate's `src` (`crates/a/src/x/mod.rs` -> `1x`)."""
    parts = Path(rel).with_suffix("").parts
    mods = [m for m in parts[parts.index("src") + 1:] if m not in ("mod", "lib", "main")]
    return "".join(f"{len(m)}{m}" for m in mods)


def defining_files(name: str) -> set[str]:
    """src/ and crates/ files holding `fn <name>(` — grep is the same authority the purity
    gate uses to resolve bodies."""
    try:
        # `fn name(` MISSES A GENERIC (`fn execute_load<R>(`) — and a miss made
        # `defining_files` empty, which made every file fail the scope filter,
        # which reported the exclusion as `no-symbol` instead of grading it. A
        # critic RED-proved that adding one type parameter to a signature turns
        # a real CONTRADICTED into a silent line of report (2026-08-29).
        got = subprocess.run(
            ["grep", "-rlE", rf"fn {name}\s*[(<]", str(ROOT / "src"), str(ROOT / "crates")],
            capture_output=True, text=True, check=False,
        ).stdout
    except OSError:
        return set()
    return {line.strip() for line in got.splitlines() if line.strip()}


def parse_lcov(lcov_path: Path) -> tuple[
    dict[str, list[tuple[str, int]]], dict[str, dict[int, int]]
]:
    """(file -> [(symbol, count)], file -> {line: hits}) from the lcov sections."""
    fns: dict[str, list[tuple[str, int]]] = {}
    lines: dict[str, dict[int, int]] = {}
    current = ""
    for line in lcov_path.read_text().splitlines():
        if line.startswith("SF:"):
            current = line[3:]
        elif line.startswith("FNDA:") and current:
            count, sym = line[5:].split(",", 1)
            fns.setdefault(current, []).append((sym, int(count)))
        elif line.startswith("DA:") and current:
            ln, hits = line[3:].split(",")[:2]
            lines.setdefault(current, {})[int(ln)] = int(hits)
    return fns, lines


def fn_signature(path: Path, name: str) -> str:
    """The text from `fn <name>` up to its opening brace — where the return
    type lives, however many lines the parameter list spans."""
    try:
        src = path.read_text()
    except OSError:
        return ""
    m = re.search(rf"\bfn {re.escape(name)}\s*[(<]", src)
    if not m:
        return ""
    brace = src.find("{", m.start())
    return src[m.start(): brace if brace != -1 else m.start()]


def body_span(path: Path, name: str) -> tuple[int, int] | None:
    """(first, last) 1-indexed line of `fn name`'s body, by brace counting."""
    try:
        src = path.read_text().splitlines()
    except OSError:
        return None
    for i, line in enumerate(src):
        if re.search(rf"\bfn {re.escape(name)}\s*[(<]", line):
            depth, started = 0, False
            for j in range(i, len(src)):
                depth += src[j].count("{") - src[j].count("}")
                if "{" in src[j]:
                    started = True
                if started and depth <= 0:
                    return (i + 1, j + 1)
            return None
    return None


def seeded_only(path: Path, name: str) -> bool:
    """Whether `fn name` is compiled only with feature `seeded`, which the measured build leaves off."""
    return re.search(rf'#\[cfg\(feature = "seeded"\)\]\n[^\n]*\bfn {re.escape(name)}\s*[(<]', path.read_text()) is not None


def body_coverage_pct(lines: dict[int, int], span: tuple[int, int]) -> int:
    """Percent of INSTRUMENTED body lines that executed. The entry COUNT says
    nothing about depth — a critic measured two adjudications false by exactly
    this distinction (2 entries, 70% of the body, reaching the return)."""
    lo, hi = span
    inst = [h for ln, h in lines.items() if lo <= ln <= hi]
    if not inst:
        return 0
    return round(100 * sum(1 for h in inst if h > 0) / len(inst))


def main(argv: list[str]) -> int:
    lcov = Path(argv[1]) if len(argv) > 1 else ROOT / "target/llvm-cov/offline.lcov"
    if not lcov.is_file():
        print(
            f"live-only-cov: no lcov at {lcov} — run "
            f"`cargo llvm-cov nextest --workspace --lcov --output-path {lcov}` first"
        )
        return 2
    per_file, per_file_lines = parse_lcov(lcov)
    contradicted: list[str] = []
    adjudicated: list[str] = []
    confirmed: list[str] = []
    unresolved: list[str] = []
    for anchor, name, want_ret, owner in live_only_functions():
        label = f"{owner}::{name}" if owner else name
        files = {f for f in defining_files(name) if anchor is None or f.endswith("/" + anchor)}
        if want_ret and len(files) > 1:
            # Keep only the definitions whose signature carries the entry's
            # return type — the structural answer to "which namesake".
            narrowed = {f for f in files if want_ret in fn_signature(Path(f), name)}
            if narrowed:
                files = narrowed
        if not files:
            # NOT a quiet report line: an exclusion whose function cannot be
            # found in src/ is either a dead mutants.toml entry or a signature
            # this tool cannot parse — both are ungradable CLAIMS, and letting
            # them pass is the absence-is-not-success defect inside the tool
            # that exists to enforce it.
            unresolved.append(label)
            continue
        # ONE file, not a set: `check` is defined in BOTH preflight/mod.rs (the
        # excluded one) and preflight/cdc_health.rs (unrelated), and summing
        # the set credited the exclusion with 52 foreign executions — the same
        # collision the file-scoping was introduced to remove, merely moved.
        # Prefer the file whose module path the v0 symbol names.
        best: tuple[int, str, int] | None = None
        for df in sorted(files):
            rel = df.removeprefix(str(ROOT) + "/")
            module = Path(rel).with_suffix("").name
            # The v0 symbol carries the WHOLE module path, so match on that
            # rather than on the bare ident: `preflight::check` (excluded) and
            # `preflight::cdc_health::check` (unrelated) share an ident, and
            # picking by file-set membership credited the exclusion with 52
            # foreign executions. Expected chain for src/preflight/mod.rs is
            # `9preflight5check`; for .../cdc_health.rs it is
            # `9preflight10cdc_health5check` — neither contains the other.
            chain = module_chain(rel)
            via = f".*{len(owner)}{owner}.*" if owner else ""
            token = re.compile(re.escape(chain) + via + re.escape(f"{len(name)}{name}") + r"(?![a-z0-9_])")
            for f, records in per_file.items():
                if not (f.endswith(rel) or rel.endswith(f) or f == rel):
                    continue
                counts = [c for sym, c in records if token.search(sym)]
                if not counts:
                    continue
                total = sum(counts)
                span = body_span(Path(df), name)
                pct = body_coverage_pct(per_file_lines.get(f, {}), span) if span else 0
                cand = (total, f"{module}: {total} exec, {pct}% of body", pct)
                # The file the EXCLUSION means is the one whose module path the
                # symbol matches; when several do, the deepest coverage wins.
                if best is None or cand[0] > best[0]:
                    best = cand
        if best is None:
            seeded = files and all(seeded_only(Path(f), name) for f in files)
            (confirmed if seeded else unresolved).append(label)
            continue
        total, detail, pct = best
        if total == 0:
            confirmed.append(label)
        elif label in ADJUDICATED:
            reason, ceiling = ADJUDICATED[label]
            if pct > ceiling:
                contradicted.append(
                    f"{label}: {detail} — ADJUDICATION EXCEEDED (ceiling {ceiling}%): "
                    f"`{reason}` no longer describes what runs offline"
                )
            else:
                adjudicated.append(f"{label}({detail})")
        else:
            contradicted.append(f"{label}: {detail} — no adjudication")
    print(f"live-only-cov over {lcov}:")
    print(f"  confirmed zero-coverage : {len(confirmed)}")
    print(f"  adjudicated (see tool)  : {len(adjudicated)}"
          + (" — " + ", ".join(adjudicated) if adjudicated else ""))
    print(f"  UNRESOLVED (no measured fn): {len(unresolved)}"
          + (" — " + ", ".join(unresolved) if unresolved else ""))
    print(f"  CONTRADICTED            : {len(contradicted)}")
    for row in contradicted:
        print(f"    {row}")
    if unresolved:
        print("    an exclusion whose fn has no source or no lcov record is an ungradable "
              "claim: fix the signature match or drop the mutants.toml entry")
    return 1 if (contradicted or unresolved) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
