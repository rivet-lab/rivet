#!/usr/bin/env python3
"""The self-test of dev/pytools/ignored_lanes.py: every failure branch goes RED on a crafted input, and each near miss stays GREEN."""

from __future__ import annotations

import datetime as dt
import json
import re
import sys
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path

if __package__:
    from . import gha_if, ignored_lanes, lane_credit, lane_reader
    from .ignored_lanes import Case, LaneError, Unit
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import gha_if  # type: ignore[no-redef]
    import ignored_lanes  # type: ignore[no-redef]
    import lane_credit  # type: ignore[no-redef]
    import lane_reader  # type: ignore[no-redef]
    from ignored_lanes import Case, LaneError, Unit  # type: ignore[no-redef]

DAY = dt.date(2026, 12, 7)
UNIVERSE = frozenset({Case("b", "m::alpha"), Case("b", "m::beta"), Case("b", "m::gamma")})
MAKEFILE = "all:\n\ttrue\n"
LANE = "cargo nextest run --run-ignored ignored-only --no-fail-fast -E 'test(alpha) or test(beta)'"
STEP = "w.yml:live:lane"
OPEN = ["cargo", "nextest", "run", "--run-ignored", "only", "-E", "test(beta)"]


def workflow(run: str = LANE, extra: str = "", on: str = "[push]", job: str = "") -> str:
    """A one-job workflow whose one step runs `run`, with `extra` lines in the step and `job` lines in the job."""
    body = "\n".join(f"          {line}" for line in run.splitlines())
    pad = "".join(f"        {x}\n" for x in extra.splitlines())
    return f"on: {on}\njobs:\n  live:\n{''.join(f'    {j}' + chr(10) for j in job.splitlines())}    steps:\n      - name: lane\n{pad}        run: |\n{body}\n"


def fake_lister(universe: frozenset[Case]) -> ignored_lanes.Lister:
    """A stand-in for nextest: a lane selects the tests whose name holds a `test(NAME)` of its `-E`, minus those named by a `--skip`."""
    def lister(args: tuple[str, ...]) -> frozenset[Case]:
        expr = args[args.index("-E") + 1] if "-E" in args else ""
        names = re.findall(r"test\(([^)]*)\)", expr)
        skips = [args[i + 1] for i, a in enumerate(args) if a == "--skip"]
        return frozenset(c for c in universe if any(n in c.name for n in (names or [""])) and not any(s in c.name for s in skips))
    return lister


def row(test: str, review: str = "2027-01-15", reason: str = "2026-12-07: nobody runs it", runs_with: str = "a nightly -E filter naming it") -> dict:
    """A `test:` ledger row."""
    return {"test": test, "reason": reason, "runs_with": runs_with, "review": review}


def step_row(step: str, condition: str) -> dict:
    """A `step:` ledger row."""
    return {"step": step, "condition": condition, "reason": "2026-12-07: the plan job decides it", "review": "2027-01-15"}


def tree(wf: str, makefile: str = MAKEFILE, pre_release: Sequence[str] = ()) -> lane_reader.Found:
    """What the lane reader finds in a crafted tree holding one workflow and a Makefile."""
    with tempfile.TemporaryDirectory() as t:
        root = Path(t)
        (root / ".github" / "workflows").mkdir(parents=True)
        (root / ".github" / "workflows" / "w.yml").write_text(wf)
        (root / "Makefile").write_text(makefile)
        return lane_reader.reachable(root, pre_release)


def run(wf: str, rows: list[dict], makefile: str = MAKEFILE, pre_release: Sequence[str] = ()) -> tuple[list[str], ignored_lanes.Measure]:
    """(problems, measure) of a crafted tree holding one workflow and a Makefile."""
    units = ignored_lanes.units_of(tree(wf, makefile, pre_release), UNIVERSE, fake_lister(UNIVERSE), lambda: OPEN)
    m = ignored_lanes.measure(UNIVERSE, units, rows)
    return ignored_lanes.verdict(m, rows, DAY), m


def raises(fn: Callable[[], object], needle: str, what: str) -> None:
    """`fn` must raise LaneError whose text holds `needle`."""
    try:
        fn()
    except LaneError as e:
        assert needle in str(e), f"{what}: raised {e!r}, wanted {needle!r}"
        return
    raise AssertionError(f"{what}: must raise, not pass")


def case_lane_verdicts() -> None:
    """A test no lane selects is RED, one a lane selects is GREEN, and each ledger row's failure branch is RED."""
    held = row("b m::gamma")
    assert run(workflow(), [held])[0] == [], "alpha and beta are in a lane and gamma is held: GREEN"
    assert any("b m::gamma: no lane" in p for p in run(workflow(), [])[0]), "a new ignored test with no lane and no row must be RED"
    widened = workflow(LANE.replace("test(beta)", "test(beta) or test(gamma)"))
    assert run(widened, [])[0] == [], "a test added to a nightly filter must be GREEN"
    assert any("stale" in p and "gamma" in p for p in run(widened, [held])[0]), "a row for a test a lane now selects must be RED (stale)"
    assert any("stale" in p for p in run(workflow(), [held, row("b m::vanished")])[0]), "a row for a test that no longer exists must be RED (stale)"
    assert any("has passed" in p for p in run(workflow(), [row("b m::gamma", review="2026-12-01")])[0]), "an expired review date must be RED"
    assert any("no `runs_with`" in p for p in run(workflow(), [{**held, "runs_with": ""}])[0]), "a row that says nothing runs it must be RED"
    assert any("must open with its date" in p for p in run(workflow(), [row("b m::gamma", reason="because")])[0]), "an undated reason must be RED"
    assert any("at least" in p for p in run(workflow(), [row("b m::gamma", runs_with="later")])[0]), "a one-word `runs_with` must be RED"
    assert any("listed twice" in p for p in run(workflow(), [held, held])[0]), "a duplicated ledger row must be RED"
    skipped = workflow(LANE + " -- --skip beta")
    assert any("m::beta: no lane" in p for p in run(skipped, [held])[0]), "a --skip that drops a test from its only lane must be RED"


def case_measure_and_blindness() -> None:
    """The universe bounds what a lane covers; a blind universe or a tree with no lane raises."""
    foreign = Case("b", "m::elsewhere")
    m = ignored_lanes.measure(UNIVERSE, [Unit("x", lane_reader.Origin("s"), frozenset({foreign, Case("b", "m::alpha")}))])
    assert set(m.covered) == {"b m::alpha"} and foreign not in m.per_lane["x"], "a lane never covers a test outside the universe"
    listing = json.dumps({"rust-suites": {"b": {"testcases": {
        "m::keep": {"ignored": True, "filter-match": {"status": "matches"}},
        "m::plain": {"ignored": False, "filter-match": {"status": "matches"}},
        "m::filtered": {"ignored": True, "filter-match": {"status": "mismatch", "reason": "expression"}}}}}})
    assert ignored_lanes.parse_listing(listing) == {Case("b", "m::keep")}, "only an ignored test the filter matches is listed"

    def wide(args: tuple[str, ...]) -> frozenset[Case]:
        """A lister that also lists a test outside the universe."""
        return UNIVERSE | {foreign}

    units = ignored_lanes.units_of(tree(workflow()), UNIVERSE, wide, lambda: OPEN)
    assert all(u.cases <= UNIVERSE for u in units), "a lane covers nothing outside the universe even when the lister lists more"
    raises(lambda: ignored_lanes.nextest_list(("--no-such-flag",)), "exited", "a failed nextest list")
    raises(lambda: ignored_lanes.universe_of(lambda a: frozenset()), "universe is blind", "an empty universe")
    raises(lambda: ignored_lanes.units_of(lane_reader.Found(), UNIVERSE, fake_lister(UNIVERSE), lambda: OPEN), "lane reader is blind", "a tree with no lane")
    with tempfile.TemporaryDirectory() as t:
        (Path(t) / "benches").mkdir()
        (Path(t) / "benches" / "b.rs").write_text("#[ignore]\nfn slow() {}\n")
        raises(lambda: ignored_lanes.universe_of(fake_lister(UNIVERSE), Path(t)), "benches/b.rs:1", "an ignored test in benches")
        (Path(t) / "benches" / "b.rs").write_text("fn fast() {}\n")
        (Path(t) / "examples").mkdir()
        (Path(t) / "examples" / "e.rs").write_text("#[ignore]\nfn slow() {}\n")
        raises(lambda: ignored_lanes.universe_of(fake_lister(UNIVERSE), Path(t)), "examples/e.rs:1", "an ignored test in examples")
    held_step = lane_reader.Origin("s", "a condition")
    assert ignored_lanes.measure(UNIVERSE, [Unit("x", held_step, frozenset())]).conditioned == {}, "a conditioned step that selects no ignored test needs no row"
    assert ignored_lanes.measure(UNIVERSE, [Unit("x", held_step, frozenset({Case("b", "m::alpha")}))]).conditioned == {"s": "a condition"}
    assert lane_credit.named(UNIVERSE, "b", ["beta"]) == {Case("b", "m::beta")} and not lane_credit.named(frozenset({Case("b", "m::alpha_beta")}), "b", ["beta"]), "named() is a whole-segment match"
    assert lane_credit.named(UNIVERSE, "other", ["beta"]) == frozenset() and len(lane_credit.named(UNIVERSE, None, ["alpha", "beta"])) == 2


def case_cargo_shapes() -> None:
    """A cargo form that could run ignored tests and is not read raises; the same form with no ignored flag is no lane."""
    ok = ("--run-ignored", "ignored-only")
    assert lane_reader.lane_args(("--test", "x", "--", "--ignored"), "cargo test") == (("--test", "x", *ok), None)
    assert lane_reader.lane_args(("--test", "x"), "cargo test") is None and lane_reader.lane_args(("--doc", "--", "--ignored"), "cargo test") is None
    read = lane_reader.lane_of
    assert read(["cargo", "+nightly", "-q", "nextest", "run", "--run-ignored", "all"]) == (("--run-ignored", "all"), None), "a toolchain and a global flag are skipped"
    assert read(["cargo", "-q", "test", "--", "--ignored"]) == (("--run-ignored", "ignored-only"), None)
    assert read(["env", "A=1", "cargo", "test", "--", "--ignored"]) is not None and read(["cargo", "build", "--release"]) is None
    for bad, needle in ((["cargo", "llvm-cov", "nextest", "--run-ignored", "all"], "llvm-cov"),
                        (["timeout", "60", "cargo", "nextest", "run", "--run-ignored", "all"], "unknown wrapper"),
                        (["bash", "-c", "cargo nextest run --run-ignored all"], "inside a shell string"),
                        (["cargo", "nextest", "run", "--no-such-flag", "--run-ignored", "all"], "--no-such-flag"),
                        (["cargo", "test", "--", "--ignored", "--bogus"], "--bogus"),
                        (["cargo", "nextest", "frobnicate", "--run-ignored", "all"], "frobnicate")):
        raises(lambda b=bad: read(b), needle, f"`{' '.join(bad)}`")
    for quiet in (["cargo", "llvm-cov", "nextest"], ["timeout", "60", "cargo", "nextest", "run"], ["cargo", "mutants", "--test-tool", "nextest"]):
        assert read(quiet) is None, f"`{' '.join(quiet)}` selects no ignored test: not a lane"
    assert lane_reader.cargo_tail(["echo", "cargo test is cool"]) is None
    raises(lambda: lane_reader.cargo_subcommand(["--bogus", "test"]), "global flag", "a cargo global flag that is not read")
    assert lane_reader.cargo_subcommand(["+nightly", "-q", "--locked", "test", "--x"]) == ("test", ("--x",))
    assert read(["cargo", "nextest", "run", "--profile", "ci", "--run-ignored", "all"]) == (("--profile", "ci", "--run-ignored", "all"), None), "--profile keeps its value in the list args"
    assert lane_reader.lane_args(("--test", "x", "--", "--ignored", "--exact", "m::alpha"), "cargo test") == (("--test", "x", *ok, "--", "--exact", "m::alpha"), None), "--exact stays a libtest argument"
    raises(lambda: lane_reader.make_calls(["make", "-C", "sub", "t"]), "other than the repo's", "make -C")
    assert lane_reader.make_calls(["echo"]) is None and lane_reader.make_calls(["make", "-j", "4", "t", "K=v"]) == [lane_reader.MakeCall("t", (("K", "v"),))]
    one = [lane_reader.MakeCall("t", ())]
    assert all(lane_reader.make_calls(["make", *flags, "t"]) == one for flags in (["-j4"], ["--jobs=4"], ["-s"], ["--keep-going"], ["-j"], ["-j", "8"])), "a read make flag leaves the target"
    for flag in ("-i", "--ignore-errors", "-n", "--dry-run", "-q", "--question", "-t", "--touch", "-ki"):
        raises(lambda f=flag: lane_reader.make_calls(["make", f, "t"]), "a flag this module does not read", f"make {flag}")
    raises(lambda: run("on: [push]\njobs:\n  j:\n    steps:\n      - run: make no-such-target\n", []), "names no Makefile target", "a make target the Makefile lacks")
    raises(lambda: lane_reader.planned_shards(["--seeds", "no-such-seed"]), "dev.seeded.shards", "a seed the planner refuses")


def case_unreadable_selectors() -> None:
    """A word that cannot be resolved, a script that cannot be tokenised and a partition that does not add up raise."""
    for wf, needle in ((workflow(LANE.replace("--no-fail-fast", "--some-new-flag")), "--some-new-flag"),
                       (workflow(LANE.replace("-E 'test(alpha) or test(beta)'", '-E "test($UNSET)"')), "cannot resolve"),
                       (workflow("cargo nextest run --run-ignored all -E 'test(alpha)"), "cannot tokenise")):
        raises(lambda w=wf: run(w, [])[1], needle, needle)
    leg = workflow(LANE.replace("--no-fail-fast", '--partition "count:${{ matrix.leg }}"'), job="strategy:\n  matrix:\n    leg: [1/3, 2/3]")
    raises(lambda: run(leg, []), "lacks part", "a partitioned lane whose matrix misses a part")
    mixed = workflow(LANE.replace("--no-fail-fast", '--partition "${{ matrix.leg }}"'), job="strategy:\n  matrix:\n    leg: [count:1/2, hash:2/2]")
    raises(lambda: run(mixed, []), "not one scheme", "partitions of two schemes")
    assert lane_reader.partition_problem(["count:1/2", "count:2/2"]) is None
    assert lane_reader.partition_problem(["count:1/2", "hash:2/2"]) and lane_reader.partition_problem(["x"])
    assert lane_reader.partition_problem(["count:1/2", "count:2/2", "oops"]), "a partition value that is no `mode:i/n` is a problem even when the others add up"
    whole = workflow(LANE.replace("--no-fail-fast", '--partition "count:${{ matrix.leg }}"'), job="strategy:\n  matrix:\n    leg: [1/2, 2/2]")
    assert run(whole, [row("b m::gamma")])[0] == [], "a partition matrix that covers every part is GREEN"


def case_make_and_pre_release() -> None:
    """A recipe reached through `make` and `$(MAKE)` is a lane; one only the pre-release root reaches is marked and counted apart."""
    chained = "all: inner\n\t@$(MAKE) inner\ninner:\n\tcargo nextest run --run-ignored all -E 'test(alpha) or test(gamma)'\n"
    via_make = "on: [push]\njobs:\n  j:\n    steps:\n      - run: make all\n"
    assert run(via_make, [row("b m::beta")], chained)[0] == [], "a make target a workflow calls is a lane through its recipe and `$(MAKE)`"
    assert any("m::gamma: no lane" in p for p in run(via_make, [row("b m::beta")], chained.replace("gamma", "nope"))[0]), "a lane that stops naming a test must be RED"
    raises(lambda: run(via_make, [], "all:\n\ttrue\nlate:\n\tcargo nextest run --run-ignored all -E 'test(beta)'\n"), "lane reader is blind", "an unreached target is no lane")
    problems, m = run(via_make, [], chained + "late:\n\tcargo nextest run --run-ignored all -E 'test(beta)'\n", pre_release=["late"])
    assert problems == [] and m.pre_release_only == {"b m::beta"} and "inner" not in m.per_lane and "make late [pre-release]" in m.per_lane, (problems, m.pre_release_only)
    assert run(via_make, [], "all:\n\t-cargo nextest run --run-ignored all -E 'test(alpha)'\n")[1].conditioned, "a `-` recipe prefix swallows the lane's exit"
    override = "all:\n\tcargo nextest run --run-ignored all $(ARGS)\n"
    over_wf = "on: [push]\njobs:\n  j:\n    steps:\n      - run: make all ARGS=\"-E 'test(alpha)'\"\n"
    assert run(over_wf, [row("b m::beta"), row("b m::gamma")], override)[0] == [], "a command-line override reaches the recipe"


def case_step_standing() -> None:
    """A step that cannot run is no lane; one the run decides, or whose failure is swallowed, counts only through a `step:` row naming its condition."""
    held = row("b m::gamma")
    raises(lambda: run(workflow(extra="if: false"), [held]), "lane reader is blind", "a step switched off by `if: false` is no lane")
    raises(lambda: run(workflow(extra="if: github.event_name == 'schedule'"), [held]), "lane reader is blind", "an `if:` false on every trigger is no lane")
    on_event = workflow(extra="if: github.event_name == 'push'")
    assert run(on_event, [held])[0] == [], "an `if:` true on a trigger is a lane with no condition"
    assert run(workflow(extra="if: ${{ always() }}"), [held])[0] == []
    unknown = workflow(extra="if: needs.plan.outputs.seen != 'true'")
    cond = "if: needs.plan.outputs.seen != 'true'"
    problems = run(unknown, [held])[0]
    assert any(STEP in p and "not known to run" in p for p in problems) and any("m::alpha: no lane" in p for p in problems), problems
    assert run(unknown, [held, step_row(STEP, cond)])[0] == [], "a step row naming the exact condition accepts the lane"
    other_row = run(unknown, [held, step_row(STEP, "if: other")])[0]
    assert any("stale" in p for p in other_row) and any("m::alpha: no lane" in p for p in other_row), "a step row for another condition is stale and accepts nothing"
    assert any("stale" in p for p in run(workflow(), [held, step_row(STEP, cond)])[0]), "a step row for an unconditional step is stale"
    for extra, text in (("continue-on-error: true", "step continue-on-error: true"), ("continue-on-error: ${{ fromJSON(needs.p.outputs.x) }}", "decided at run time")):
        m = run(workflow(extra=extra), [held])[1]
        assert text in m.conditioned.get(STEP, ""), (extra, m.conditioned)
    assert "handler" in run(workflow(LANE + " || true"), [held])[1].conditioned[STEP]
    assert run(workflow("true || true\n" + LANE), [held])[1].conditioned == {}, "a swallowed command is not the lane after it"
    for on, extra, flagged in (("[push, schedule]", "continue-on-error: ${{ github.event_name == 'schedule' }}", True),
                               ("[schedule, push]", "continue-on-error: ${{ github.event_name == 'schedule' }}", True),
                               ("[push, schedule]", "continue-on-error: ${{ github.event_name == 'pull_request' }}", False),
                               ("[push]", "continue-on-error: ${{ github.event_name == 'schedule' }}", False),
                               ("[push, schedule]", "continue-on-error: ${{ github.event_name == 'push' }}", True)):
        assert bool(run(workflow(on=on, extra=extra), [held])[1].conditioned) is flagged, (on, extra, "continue-on-error is judged on every trigger the step runs on")
    assert run(workflow(on="[push, schedule]", extra="if: github.event_name == 'push'\ncontinue-on-error: ${{ github.event_name == 'schedule' }}"), [held])[1].conditioned == {}, "continue-on-error on a trigger the `if:` rules out does not count"
    dispatch = workflow(on="[push, workflow_dispatch]", extra="if: github.event_name == 'workflow_dispatch'")
    raises(lambda: run(dispatch, [held]), "lane reader is blind", "a step that runs on workflow_dispatch only is no lane")
    raises(lambda: run(workflow(on="workflow_dispatch"), [held]), "lane reader is blind", "a workflow that is only started by hand has no lane")
    assert run(workflow(on="[push, workflow_dispatch]"), [held])[0] == [], "a push step under a workflow that is also dispatchable is a lane"
    off = "  gate:\n    if: false\n    runs-on: x\n    steps:\n      - run: echo\n"
    raises(lambda: run(workflow(job="needs: gate") + off, [held]), "lane reader is blind", "a job whose needs job never runs is dead")
    raises(lambda: run(workflow(job="needs: [other, gate]") + off + "  other:\n    runs-on: x\n    steps:\n      - run: echo\n", [held]), "lane reader is blind", "a dead job in a needs list kills the job")
    assert run(workflow(job="needs: gate\nif: always()") + off, [held])[0] == [], "a job that names always() runs after a skipped needs job"
    assert run(workflow(job="needs: other") + "  other:\n    runs-on: x\n    steps:\n      - run: echo\n", [held])[0] == [], "a job whose needs job runs is alive"
    assert run(workflow(job="if: needs.p.outputs.s != 'true'"), [held])[1].conditioned[STEP].startswith("job if:")
    raises(lambda: run(workflow(extra="if: hashFiles('x')"), [held]), "hashFiles", "an `if:` function that is not read")
    raises(lambda: run(workflow(job="if: hashFiles('x')"), [held]), "hashFiles", "a job `if:` function that is not read is a LaneError")


RC = "set +e\n" + LANE + ' 2>&1 | tee out.log\nrc=${PIPESTATUS[0]}\necho "$rc" > code\nexit "$rc"'
KEPT = {
    "plain": LANE, "and": LANE + " && echo ok", "or exit 1": LANE + " || exit 1", "or exit 255": LANE + " || exit 255", "set +e last": "set +e\n" + LANE,
    "set -e again": "set +e\nset -e\n" + LANE + "; true", "set -o errexit again": "set +e\nset -o errexit\n" + LANE + "; true", "set -euo pipefail": "set -euo pipefail\n" + LANE + "\necho done",
    "continued": LANE.replace(" --no-fail-fast", " \\\n --no-fail-fast"), "middle of the last chain": "cd . && " + LANE + " && echo ok", "after a background job": "sleep 1 &\n" + LANE,
    "env prefix": "X=1 " + LANE, "captured by status": "set +e\n" + LANE + '\nrc=$?\nexit $rc', "captured by pipestatus": RC, "braced": RC.replace('"$rc"', "${rc}"),
    "read by echo": RC.replace('echo "$rc" > code', 'echo "$rc"'), "a later plain command": LANE + "\necho done\nls",
}
REFUSED = {
    "or echo": LANE + " || echo failed", "or true": LANE + " || true", "or exit 0": LANE + " || exit 0", "or exit 00": LANE + " || exit 00", "or exit 256": LANE + " || exit 256",
    "or bare exit": LANE + " || exit", "or exit status": LANE + " || exit $?", "or exit then more": LANE + " || exit 1 && echo ok", "set +e then echo": "set +e\n" + LANE + "\necho done",
    "if !": "if ! " + LANE + "; then echo no; fi", "if": "if " + LANE + "; then echo yes; fi", "pipe": LANE + " | tee log", "pipe under pipefail": "set -o pipefail\n" + LANE + " | tee log",
    "errexit off then true": "set +e\n" + LANE + "; true", "trap": "trap 'exit 0' EXIT\n" + LANE, "trap by builtin": "builtin trap 'exit 0' EXIT\n" + LANE, "background": LANE + " &\nwait",
    "subshell": "(" + LANE + ")", "group": "{ " + LANE + "; }", "while": "while " + LANE + "; do sleep 1; done", "for": "for x in a; do\n" + LANE + "\ndone", "case": "case x in\nx) " + LANE + " ;;\nesac",
    "function": "f() { " + LANE + "; }\nf", "function keyword": "function f { " + LANE + "; }\nf", "bang": "! " + LANE, "time": "time " + LANE,
    "heredoc before": "cat <<EOF\nx\nEOF\n" + LANE, "heredoc after": LANE + "\ncat <<EOF\nx\nEOF", "eval": "eval true\n" + LANE, "source": "source env.sh\n" + LANE, "dot": ". env.sh\n" + LANE,
    "exec": "exec true\n" + LANE, "alias": "alias cargo=true\n" + LANE, "set -n": "set -n\n" + LANE, "set bare": "set\n" + LANE, "set --": "set -- a\n" + LANE, "set -o posix": "set -o posix\n" + LANE,
    "set in a branch": "if true; then set +e; fi\n" + LANE, "exit before": "exit 0\n" + LANE, "exit after": LANE + "\nexit 0",
    "wrong pipe slot": RC.replace("[0]", "[1]"), "last status of a pipe": LANE + " | tee log\nrc=$?\nexit $rc", "captured not raised": RC.replace('exit "$rc"', "echo end"),
    "raised another": RC.replace('exit "$rc"', "exit 0"), "reassigned": RC.replace('exit "$rc"', 'rc=0\nexit "$rc"'), "printf -v": RC.replace('exit "$rc"', 'printf -v rc 0\nexit "$rc"'),
    "read -r": RC.replace('exit "$rc"', 'read -r rc\nexit "$rc"'), "declare": RC.replace('exit "$rc"', 'declare rc=0\nexit "$rc"'), "arithmetic": RC.replace('exit "$rc"', '((rc=0))\nexit "$rc"'),
    "named elsewhere": RC.replace('echo "$rc" > code', 'echo "done $rc" > code'), "exit in a subshell": RC.replace('exit "$rc"', '(exit "$rc")'),
    "conditional exit": RC.replace('exit "$rc"', 'test -f x || exit "$rc"'), "exit in a loop": RC.replace('exit "$rc"', 'for x in a; do exit "$rc"; done'),
    "exit in a branch": RC.replace('exit "$rc"', 'if test -f x; then exit "$rc"; fi'), "exit not last": RC + "\necho after", "capture after &&": LANE + ' && rc=$?\nexit "$rc"',
    "capture not right after": "set +e\n" + LANE + '\necho x\nrc=$?\nexit "$rc"', "lane after ||": "true || " + LANE, "lane after a pipe": "echo x | " + LANE,
    "and then true": LANE + " && echo ok; true", "a later group": LANE + "\n{ echo x; }", "a later subshell": LANE + "\n(echo x)", "a later if": LANE + "\nif true; then echo x; fi",
    "pipefail turned off": "set -o pipefail\nset +o pipefail\n" + LANE + " | tee log",
    "set in a skipped group": "set +e\ntrue || {\nset -e\n}\n" + LANE + "\necho done", "multi-line group": "{\n" + LANE + "\n}", "multi-line case": "case x in\nx)\n" + LANE + "\n;;\nesac", "later time": LANE + "\ntime echo x", "later bang": LANE + "\n! true",
    "export lane": "export " + LANE, "shadowing function": "cargo() { true; }\n" + LANE, "printf read": RC.replace('echo "$rc" > code', 'printf "$rc"'),
    "loop piped into the lane": "set +e\nfor x in a; do true; done | " + LANE + ' | tee out.log\nrc=${PIPESTATUS[1]}\nexit "$rc"',
    "export capture": RC.replace("rc=${PIPESTATUS[0]}", "export rc=${PIPESTATUS[0]}"), "export exit": RC.replace('exit "$rc"', 'export exit "$rc"'),
    "group between capture and exit": RC.replace('echo "$rc" > code', "{ echo x; }"),
}


def case_exit_status() -> None:
    """A lane's exit status counts only in the two shapes this module reads; every other shape, listed here, is conditioned."""
    held = row("b m::gamma")
    for name, text in REFUSED.items():
        assert run(workflow(text), [held])[1].conditioned.get(STEP), f"{name}: a shape the grammar does not read must need a row"
    for name, text in KEPT.items():
        assert run(workflow(text), [held])[1].conditioned == {}, f"{name}: the exit status reaches the step's"
    assert "background" in run(workflow(REFUSED["background"]), [held])[1].conditioned[STEP], "a background lane says so"
    assert "handler" in run(workflow(REFUSED["or echo"]), [held])[1].conditioned[STEP]
    assert run(workflow(RC, extra="shell: bash"), [held])[1].conditioned == {} and run(workflow(LANE, extra="shell: sh"), [held])[1].conditioned == {}
    assert run(workflow(RC, extra="shell: sh"), [held])[1].conditioned, "`shell: sh` has no PIPESTATUS"
    assert run(workflow(RC, job="defaults:\n  run:\n    shell: bash"), [held])[1].conditioned == {}, "a job default shell is read"
    assert "shell `pwsh`" in run(workflow(LANE, extra="shell: pwsh"), [held])[1].conditioned[STEP], "a shell that is not read keeps no lane"


def case_recipes_and_make_settings() -> None:
    """A recipe line is its own shell without errexit; a Makefile or command line that changes how recipes run or end raises."""
    held = row("b m::gamma")
    wf = "on: [push]\njobs:\n  j:\n    steps:\n      - run: make all\n"
    recipe = "all:\n\t" + LANE + "\n"
    assert run(wf, [held], recipe)[1].conditioned == {} and run(wf, [held], recipe.replace("\t", "\t@"))[1].conditioned == {}
    assert "`-` recipe prefix" in run(wf, [held], recipe.replace("\t", "\t-"))[1].conditioned["w.yml:j:step 1"]
    assert run(wf, [held], recipe + "\t@true\n")[1].conditioned == {}, "a later recipe line is its own shell: the lane's line keeps its status"
    assert run(wf, [held], recipe.rstrip() + "; true\n")[1].conditioned, "a recipe line runs without errexit: `lane; true` swallows"
    assert run(wf, [held], recipe.rstrip() + " && true\n")[1].conditioned == {}
    assert run(wf, [held], recipe.replace("\t", "\tset -e; ").rstrip() + "; true\n")[1].conditioned == {}, "`set -e` in the line turns errexit on"
    assert run(wf, [held], recipe.rstrip() + " | tee x\n")[1].conditioned, "a recipe pipe has no pipefail"
    for settings in (".IGNORE:\n", ".ONESHELL:\n", ".SHELLFLAGS = -c\n", "SHELL = /bin/zsh\n", ".IGNORE: all\n", "MAKEFLAGS += -i\n", "export SHELL := /bin/zsh\n", "override MAKEFLAGS += -i\n", "  SHELL = zsh\n",
                     "ifeq (a,a)\n  .IGNORE:\nendif\n", "define x\nSHELL=y\nendef\n", "GNUMAKEFLAGS = -i\n", "$(eval SHELL := zsh)\n", "include other.mk\n", "-include other.mk\n", "  .ONESHELL:\n"):
        raises(lambda t=settings: run(wf, [held], t + recipe), "Makefile", f"Makefile `{settings.strip()}`")
    assert run(wf, [held], "HERE := $(SHELL) ${MAKEFLAGS} $$SHELL\n" + recipe)[1].conditioned == {}, "a read of SHELL or MAKEFLAGS is no setting"
    raises(lambda: run(wf, [held], "all:\n\tSHELL=zsh " + LANE + "\n"), "Makefile", "a recipe line that sets SHELL")
    for call in ("make all SHELL=/bin/zsh", "make all MAKEFLAGS=-i", "make all GNUMAKEFLAGS=-i", "make -i all", "make --ignore-errors all"):
        raises(lambda c=call: run(wf.replace("make all", c), [held], recipe), "make", f"`{call}`")
    raises(lambda: run(workflow("make all", extra="env:\n  MAKEFLAGS: -i"), [held], recipe), "MAKEFLAGS", "a step env that sets MAKEFLAGS")
    raises(lambda: run(workflow("make all", job="env:\n  SHELL: zsh"), [held], recipe), "SHELL", "a job env that sets SHELL")
    raises(lambda: run(workflow("export MAKEFLAGS=-i\nmake all"), [held], recipe), "MAKEFLAGS", "a script that exports MAKEFLAGS")
    assert run(wf, [held], "all:\n\t" + LANE + " $(if $(Y),--no-fail-fast,)\n")[1].conditioned == {}, "a make function in a recipe is make text, not a shell subshell"
    assert run(wf, [held], "all:\n\techo $(if $(Y),a,b) && " + LANE + "\n")[1].conditioned == {}, "a make `if` function is not a shell `if`"
    assert lane_reader.drop_make_calls("a $(if x,y) b $$(date) $(shell ls $(X)) c") == "a  b $$(date)  c"


def case_events_and_dead_jobs() -> None:
    """Only push, pull_request, schedule and merge_group make a lane; a job after a skipped job runs only when its `if:` evaluates a status function true."""
    held = row("b m::gamma")
    for on in ("workflow_call", "workflow_run", "repository_dispatch", "[workflow_dispatch, workflow_call]", "release"):
        raises(lambda o=on: run(workflow(on=o), [held]), "lane reader is blind", f"a workflow started only by {on} has no lane")
    for on in ("[push]", "[pull_request]", "[schedule]", "[merge_group]", "[workflow_call, push]"):
        assert run(workflow(on=on), [held])[0] == [], f"{on} makes a lane"
    off = "  gate:\n    if: false\n    runs-on: x\n    steps:\n      - run: echo\n"
    for cond in ("always()", "!cancelled()", "${{ always() && github.event_name == 'push' }}"):
        assert run(workflow(job=f"needs: gate\nif: \"{cond}\"") + off, [held])[0] == [], f"`{cond}` runs after a skipped job"
    assert run(workflow(job="needs: gate\nif: \"always() && needs.p.outputs.x == 'y'\"") + off, [held])[1].conditioned[STEP].startswith("job if:"), "an unknown output keeps the job a conditioned lane"
    for cond in ("failure()", "github.event_name == 'push'", "always() && github.event_name == 'schedule'", "success()", "needs.gate.result == 'skipped'"):
        raises(lambda c=cond: run(workflow(job=f"needs: gate\nif: \"{c}\"") + off, [held]), "lane reader is blind", f"`{cond}` does not run after a skipped job")


def case_matrix_and_planner() -> None:
    """Matrix combinations follow include/exclude, a planner-resolved matrix is read through its planner, and an unresolved one is unknown."""
    grid = lane_reader.combos({"a": [1, 2], "exclude": [{"a": 2}], "include": [{"a": 1, "b": "x"}, {"a": 9}]}, lambda e: None)
    assert grid == [{"a": 1, "b": "x"}, {"a": 9}], grid
    assert lane_reader.combos({"slice": "${{ fromJSON(needs.p.outputs.m) }}"}, lambda e: [0, 1]) == [{"slice": 0}, {"slice": 1}]
    assert lane_reader.combos("${{ fromJSON(x) }}", lambda e: None) is None and lane_reader.combos(None, lambda e: None) == [{}]
    assert lane_reader.matrix_value({"p": {"n": True}}, "p.n") == "true" and lane_reader.matrix_value({}, "p") is None
    from dev.release_oracle import live_modules
    assert lane_reader.planned_slices(["plan", "5"]) == live_modules.matrix_of(5) == {"slice": [0, 1, 2, 3, 4, 5]}
    raises(lambda: lane_reader.planned_slices(["plan"]), "not `plan N`", "a planner call that is not read")
    seeds = lane_reader.planned_shards(["--seeds", "@unresolved(${{ inputs.seeds }})@"])
    assert seeds and all({"index", "stack", "seeds"} <= set(s) for s in seeds), "an unresolved seed list plans every seed"


def case_gate_credit() -> None:
    """The gate credits a half only through the stages its argv selects, and the plan of that half."""
    from dev.release_oracle import halves, live_modules
    from dev.release_oracle.core import DEVBOX, HOSTED

    every = frozenset(Case(lane_credit.LIVE_SUITE, f"{m}::{n}") for part in (HOSTED, DEVBOX) for m, names in live_modules.run_plan(part).items() for n in names)
    runs = live_modules.dedicated_runs()
    every |= frozenset(Case(lane_credit.LIVE_SUITE, f"{m}::{n}") for pairs in runs.values() for m, n in pairs)
    by_half = {half: {Case(lane_credit.LIVE_SUITE, f"{m}::{n}") for st, pairs in runs.items() if halves.stage_half(st) == half for m, n in pairs} for half in (HOSTED, DEVBOX)}
    devbox = lane_credit.gate_credit(["--half", "devbox"], every)
    plan = {Case(lane_credit.LIVE_SUITE, f"{m}::{n}") for m, names in live_modules.run_plan(DEVBOX).items() for n in names}
    dedicated = by_half[DEVBOX]
    assert plan and dedicated and set(devbox) >= {"gate:devbox"} and devbox["gate:devbox"] >= plan | dedicated, "the devbox half credits its plan and its dedicated stages"
    assert devbox["gate:devbox"] == plan | dedicated, "the devbox half credits its plan and its own stages' tests, no other half's"
    assert "gate:hosted" not in devbox, "the devbox half credits no hosted test"
    zero = lane_credit.gate_credit(["--half", "hosted", "--live-shard", "0/5"], every)["gate:hosted"]
    assert zero == by_half[HOSTED] and not zero & plan, "slice 0 runs the hosted stages' own dedicated tests and no live plan"
    for argv in (["--live-shard", "0/5"], ["--half", "devbox", "--live-shard", "1/5"]):
        raises(lambda a=argv: lane_credit.gate_credit(a, every), "refuses its argv", f"{' '.join(argv)}: a slice names the hosted half, so the devbox live stage never runs one")
    third = lane_credit.gate_credit(["--half", "hosted", "--live-shard", "3/5"], every)["gate:hosted"]
    assert third and not third & dedicated and third == {Case(lane_credit.LIVE_SUITE, f"{m}::{n}") for m, names in live_modules.run_plan(HOSTED, (3, 5)).items() for n in names}
    assert lane_credit.gate_credit(["--self-test"], every) == {} and lane_credit.gate_credit(["--list-stages"], every) == {}
    assert set(lane_credit.gate_credit(["--island", "--no-cloud"], every)) <= {"gate:seeded recall"}, "the island runs measuring stages, no live plan"
    raises(lambda: lane_credit.gate_credit(["--engines", "mysql"], every), "narrows", "a narrowed gate run")
    raises(lambda: lane_credit.gate_credit(["--no-such-flag"], every), "refuses its argv", "an argv the gate's parser refuses")
    raises(lambda: lane_credit.gate_credit(["--half", "@unresolved($X)@"], every), "cannot resolve", "an unresolved gate argument")


def sabotage_name() -> str:
    """The test name of the first sabotage-matrix cell that names one."""
    import yaml

    from dev.pytools import property_refusal_names_true_cause as prnc

    doc = yaml.safe_load((lane_credit.ROOT / "docs" / "sabotage-matrix.yaml").read_text())
    return next(c["test"] for _, _, c in prnc.sabotage_cells(doc) if "test" in c)


def seeded_universe() -> frozenset[Case]:
    """Every cell the manifest names in the binary the recall run picks for it, plus a same-named decoy in another binary."""
    from dev.seeded import recall

    cells = {c for r in lane_credit.manifest_rows() if not r.na for c in r.cells}
    own = {Case(b, c.removeprefix(recall.LIB)) for c in cells for b in lane_credit.cell_binaries(c)}
    return frozenset(own | {Case("decoy", c.name) for c in own})


def case_seeded_and_gate_seeds() -> None:
    """The seeded rows a run grades follow its argv: the selected seeds, the platform rows, the half's seeds; only the cell's own binary is credited."""
    from dev.release_oracle import halves

    universe = seeded_universe()
    label = lane_credit.SEEDED_LABEL
    full = lane_credit.seeded_credit([], universe)[label]
    assert full and not any(c.binary == "decoy" for c in full), "a cell is credited in the binary the recall run picks, not in a same-named test elsewhere"
    plat = lane_credit.seeded_credit(["--platform-rows"], universe)[label]
    assert plat and plat < full, "--platform-rows grades fewer cells than the whole manifest"
    seed = sorted(halves.half_seeds("devbox"))[0]
    one = lane_credit.seeded_credit(["--seeds", seed], universe)[label]
    assert one and one < full, "--seeds grades the named seed's cells only"
    gate = f"gate:{label}"
    assert lane_credit.gate_credit(["--island", "--no-cloud", "--hosted"], universe) == {gate: plat}, "the island grades the platform rows"
    live_only = {k: v for k, v in lane_credit.gate_credit(["--half", "devbox"], universe).items() if v}
    assert live_only == {}, "a gate run without --with-seeded-recall credits no seeded cell, and no live test outside the universe"
    assert lane_credit.gate_credit(["--with-seeded-recall"], universe)[gate] == full, "the whole gate with seeded recall grades every row"
    devbox = lane_credit.gate_credit(["--half", "devbox", "--with-seeded-recall"], universe)[gate]
    assert devbox and devbox < full, "a half grades the seeds `halves` places there"
    assert gate not in lane_credit.gate_credit(["--half", "hosted", "--with-seeded-recall"], universe), "the hosted half grades no seed in the gate"
    foreign = frozenset({Case(lane_credit.LIVE_SUITE, "elsewhere::t")})
    got = lane_credit.refusal_credit(("live",), foreign, lambda: {sabotage_name(): ["other::t"]})
    assert not any(got.values()), "the refusal script credits nothing outside the universe"


def case_entries() -> None:
    """The workflow's Python entries are read from argv, and each owner's own parser decides what they run."""
    wf = workflow("python3 -m dev.release_oracle --half devbox\nuv run python -m dev.seeded --seeds a --engines postgres\n"
                  "python3 dev/pytools/property_refusal_names_true_cause.py live\npython -m dev.release_oracle.open_defects\npython -m dev.releaseX")
    with tempfile.TemporaryDirectory() as t:
        root = Path(t)
        (root / ".github" / "workflows").mkdir(parents=True)
        (root / ".github" / "workflows" / "w.yml").write_text(wf.replace("run: |", "run: |\n          cargo nextest list"))
        (root / "Makefile").write_text(MAKEFILE)
        found = lane_reader.reachable(root)
    assert [(e.kind, e.argv) for e in found.entries] == [("gate", ("--half", "devbox")), ("seeded", ("--seeds", "a", "--engines", "postgres")),
                                                          ("refusal", ("live",)), ("open_defects", ())], found.entries
    name = sabotage_name()
    universe = frozenset({Case(lane_credit.LIVE_SUITE, f"a::{name}"), Case(lane_credit.LIVE_SUITE, f"b::{name}")})
    assert lane_credit.refusal_credit(("live",), universe, lambda: {name: [f"a::{name}"]}) == {"refusal names the true cause (live)": frozenset({Case(lane_credit.LIVE_SUITE, f"a::{name}")})}
    twice = lane_credit.refusal_credit(("live",), universe, lambda: {name: [f"a::{name}", f"b::{name}"]})
    assert not any(twice.values()), "a name two live_suite tests carry is run by neither"
    raises(lambda: lane_credit.refusal_credit(("sweep",), universe), "only `live`", "a refusal script argv that is not read")
    got = ignored_lanes.entry_units(lane_reader.Entry("open_defects", (), lane_reader.Origin("s")), UNIVERSE, fake_lister(UNIVERSE), lambda: OPEN, None)
    assert [(u.label, u.cases) for u in got] == [("open-defects (open_defects.RUN)", frozenset({Case("b", "m::beta")}))]
    raises(lambda: ignored_lanes.entry_units(lane_reader.Entry("nope", (), lane_reader.Origin("s")), UNIVERSE, fake_lister(UNIVERSE), lambda: OPEN, None), "no credit", "an unknown entry kind")
    seeded = lane_credit.seeded_credit(["--self-test"], UNIVERSE)
    assert seeded == {} and lane_credit.seeded_credit(["--build-archive", "x"], UNIVERSE) == {}
    raises(lambda: lane_credit.seeded_credit(["--seeds", "no-such-seed"], UNIVERSE), "unknown seed", "a seed the manifest does not hold")


def case_ledger_shapes() -> None:
    """A ledger row is a test row or a step row; anything else raises, and a test the ledger holds counts in the summary."""
    with tempfile.TemporaryDirectory() as t:
        path = Path(t) / "l.yaml"
        for text in ("- reason: x\n", "- test: a\n  step: b\n", "just text\n"):
            path.write_text(text)
            raises(lambda: ignored_lanes.load_ledger(path), "want a list of rows" if text == "just text\n" else "not", f"ledger {text!r}")
        path.write_text("")
        assert ignored_lanes.load_ledger(path) == []
    assert ignored_lanes.kind_of(step_row("s", "c")) == "step" and ignored_lanes.key_of(row("b m::x")) == "b m::x"
    assert any("has no `condition`" in p for p in ignored_lanes.row_problems([{**step_row("s", "c"), "condition": ""}], DAY))


def self_test() -> int:
    """Run every case; the gha_if self-test runs first."""
    assert gha_if.self_test() == 0
    for fn in (case_lane_verdicts, case_measure_and_blindness, case_cargo_shapes, case_unreadable_selectors, case_make_and_pre_release,
               case_step_standing, case_exit_status, case_recipes_and_make_settings, case_events_and_dead_jobs, case_matrix_and_planner, case_gate_credit, case_seeded_and_gate_seeds, case_entries, case_ledger_shapes):
        fn()
    print("ignored_lanes self-test: ok")
    return 0


if __name__ == "__main__":
    sys.exit(self_test())
