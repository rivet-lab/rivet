"""Grade a live suite's self-skip log: libtest prints `ok` for a test that returned early, so
`skip_live` writes `RIVET-SKIP <module::fn> — <why>` to a file, and this reads it the way the gate
does. A skip is explained by `core.SKIP_ALLOWED` (the gate's list) or by a prerequisite the lane
declares it lacks (`--lacking NAME`, matched against the reason); any other skip is a test the lane
was to run and did not.

    python3 -m dev.release_oracle.skip_census target/rivet-skips.log --lacking BIGQUERY_TEST_PROJECT

`--verdicts LOG --lane ci|gate` grades the rig oracle's verdict log (`RIVET-ORACLE-<VERDICT> <test>
[<export>] — <detail>`, tests/common/verify.rs) instead: a passing test's stderr is hidden, so the
log is the only proof the oracle ran. A run that did not exit 0 logs REFUSED (graded against its
pre-run snapshot, tests/common/refusal.rs) or UNGRADED (the test crashed it); both are reported. A run that exited 0 and that
the oracle did not grade in full fails the CI lane by name, unless another run of the same log graded what it
owed: a capped run is paid by the stream's next one, a backfill recipe by the stream it feeds.

    python3 -m dev.release_oracle.skip_census --verdicts target/rivet-oracle.log --lane ci

`--legs-result RESULT` is the result of the matrix job that wrote the logs (`needs.e2e.result`): anything but `success`
means a leg was cancelled or failed and its log is missing or short, so neither census grades it.
"""
from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
import tempfile
from pathlib import Path

from .core import SKIP_ALLOWED, self_skipped


def unexplained(skips: dict[str, str], lacking: list[str]) -> dict[str, str]:
    """The skips neither `SKIP_ALLOWED` nor a `lacking` prerequisite named in the reason explains."""
    return {t: why for t, why in skips.items()
            if t not in SKIP_ALLOWED and not any(l in why for l in lacking)}


#: A CDC stream's first run is SKIP when it delivered nothing and PARTIAL when it delivered some (timing decides), so one ceiling counts both.
FIRST_RUN = {"SKIP": "the stream's first run delivered nothing", "PARTIAL": "the stream's first graded run"}

#: A `cdc.backfill` recipe's run is SKIP by design (tests/common/verify.rs): the recipe feeds the CDC export's stream, which the same test grades.
BACKFILL = "a `cdc.backfill` recipe feeds its CDC export's stream"

#: The verdicts that grade a run against the source or the stream.
GRADED = ("PASS", "FAIL", "XFAIL", "PARTIAL")

#: Per lane, the classes of ungraded runs it refuses; the gate also runs the modules CI skips, and refuses a CDC stream's ungraded first run only.
UNGRADED = {"ci": ("first-run", "skip", "partial"), "gate": ("first-run",)}

#: A verdict line: verdict, test, export, detail.
VERDICT_LINE = re.compile(r"RIVET-ORACLE-([A-Z]+) (\S+) \[(.*?)\] — (.*)")


def ungraded_class(verdict: str, detail: str) -> str | None:
    """The class of a run the oracle did not grade in full (`first-run`, `backfill`, `skip`, `partial`), or None for any other verdict."""
    if verdict not in FIRST_RUN:
        return None
    if FIRST_RUN[verdict] in detail:
        return "first-run"
    return "backfill" if verdict == "SKIP" and BACKFILL in detail else verdict.lower()


def ungraded_runs(text: str, lane: str) -> list[str]:
    """One line per run of the classes `lane` refuses, naming the test, the export and the oracle's reason."""
    rows = (VERDICT_LINE.match(l) for l in text.splitlines())
    return [f"{m[2]} [{m[3]}]: the oracle did not grade this run in full ({m[1]}): {m[4]}"
            for m in rows if m and ungraded_class(m[1], m[4]) in UNGRADED[lane]]


def verdict_counts(text: str) -> Counter:
    """Verdict lines per verdict, plus the runs not graded in full per class (`ungraded_class`)."""
    n: Counter = Counter()
    for m in filter(None, map(VERDICT_LINE.match, text.splitlines())):
        n.update(filter(None, (m[1], ungraded_class(m[1], m[4]))))
    return n


#: Reads repeated in one lane after the reader crashed in native code (tests/common/verify.rs); more means the reader is broken, not unlucky.
RERUN_CEILING = 3  # ratchet-pin: rig-oracle-rerun (review 2027-02-01)

#: What a known defect of a run that did not exit 0 says (tests/common/refusal.rs): it compares no source, so it pays no deferral.
REFUSAL_XFAIL = " — [a failed run left: "


def unpaid_deferrals(text: str) -> list[str]:
    """Every DEFERRED verdict no later graded verdict of the same test and export follows: a capped run whose remainder nothing graded."""
    out, owed = [], {}
    for l in text.splitlines():
        m = re.match(r"RIVET-ORACLE-([A-Z]+) (\S+) \[(.*?)\] — ", l)
        if not m:
            continue
        verdict, who = m.group(1), (m.group(2), m.group(3))
        if verdict == "DEFERRED":
            owed[who] = l
        elif verdict in GRADED and REFUSAL_XFAIL not in l:
            owed.pop(who, None)
    for (test, export), l in owed.items():
        out.append(f"{test} [{export}]: a capped run deferred its remainder and no later run of the stream was graded")
    return out


def unpaired_backfills(text: str) -> list[str]:
    """Every `cdc.backfill` SKIP whose test graded no other export: a recipe that feeds a stream nothing read back."""
    graded: dict[str, set[str]] = {}
    out = []
    rows = [re.match(r"RIVET-ORACLE-([A-Z]+) (\S+) \[(.*?)\] — (.*)", l) for l in text.splitlines()]
    for m in filter(None, rows):
        if m.group(1) in GRADED:
            graded.setdefault(m.group(2), set()).add(m.group(3))
    for m in filter(None, rows):
        if m.group(1) == "SKIP" and BACKFILL in m.group(4) and not graded.get(m.group(2), set()) - {m.group(3)}:
            out.append(f"{m.group(2)} [{m.group(3)}]: a backfill recipe fed a stream and no other export of the test was graded")
    return out


def verdict_reasons(text: str) -> Counter:
    """SKIP/PARTIAL/OFF lines per reason, numbers folded to N."""
    out: Counter = Counter()
    for l in text.splitlines():
        m = re.match(r"RIVET-ORACLE-(SKIP|PARTIAL|OFF|REFUSED|UNGRADED) [^—]*— (.*)", l)
        if m:
            why = re.sub(r" \{.*$", "", re.sub(r"grade(-load|-stdout)? \d+ ms: ?", "", m.group(2)))
            why = re.sub(r"`[^`]*`", "`X`", re.sub(r"=\S+;", "=X;", why))
            out[f"{m.group(1)} {re.sub(r'[0-9]+', 'N', why)}"] += 1
    return out


def verdict_errors(text: str, lane: str) -> list[str]:
    """What is wrong with a lane's verdict log: no verdict, no PASS, or a run nothing graded in full."""
    if not text.strip():
        return ["no rig oracle verdict was logged - the oracle did not run"]
    n = verdict_counts(text)
    if not n["PASS"]:
        return ["the rig oracle logged no PASS verdict"]
    errs = ungraded_runs(text, lane) + unpaid_deferrals(text) + unpaired_backfills(text)
    if n["RERUN"] > RERUN_CEILING:
        errs.append(f"{n['RERUN']} RERUN verdicts, ceiling {RERUN_CEILING}: the oracle's reader crashes too often to call it chance")
    return errs


def verdict_report(text: str, lane: str) -> list[str]:
    """The counts a lane's census prints: per class, per reason, and the classes the lane refuses."""
    n = verdict_counts(text)
    out = [f"{v} {n[v]}" for v in ("PASS", "PARTIAL", "DEFERRED", "XFAIL", "SKIP", "OFF", "REFUSED", "UNGRADED", "RERUN", "FAIL")]
    out += [f"backfill SKIPs paired with a graded stream: {n['backfill']}"]
    out += ["per reason (numbers folded to N):"] + [f"{c:7d} {r}" for r, c in verdict_reasons(text).most_common()]
    out += [f"not graded in full, {what}: {n[what]}" for what in UNGRADED[lane]]
    return out


def verify_oracle_verdict_census(led, log: Path | None = None, may_be_empty: bool = False) -> None:
    """Gate cell: the rig oracle graded the live modules this gate ran, and every CDC stream's first run among them; `may_be_empty` records a DESIGN skip, not a FAIL, for a log with no verdict."""
    import os

    from .core import SkipCause

    log = log or Path(os.environ.get("RIVET_ORACLE_LOG", ""))
    led.phase(f"Rig oracle verdict census · {log}")
    text = log.read_text() if log.is_file() else ""
    if may_be_empty and not text.strip():
        led.skipped("-", "-", "oracle-verdict-census", "-", "rig oracle verdict census: this slice ran no test the rig oracle grades", cause=SkipCause.DESIGN)
        return
    for line in verdict_report(text, "gate"):
        print(f"  {line}")
    errs = verdict_errors(text, "gate")
    for e in errs:
        led.failed("all", "-", "oracle-verdict-census", "-", f"rig oracle verdict census: {e} ({log})", "census")
    if not errs:
        n = verdict_counts(text)
        led.passed("all", "-", "oracle-verdict-census", "-",
                   f"rig oracle verdict census: first CDC runs ungraded {n['first-run']}, PASS {n['PASS']}, SKIP {n['SKIP']}, "
                   f"PARTIAL {n['PARTIAL']}, OFF {n['OFF']}", "census")


def legs_refusal(result: str) -> str | None:
    """Why a log written by a matrix whose job result is `result` is not graded, or None when every leg succeeded."""
    if result == "success":
        return None
    return (f"the E2E legs ended `{result or 'unknown'}`, not `success`: a leg that was cancelled or failed left no log or a short one, "
            "so this census would grade a partial log")


def _lacking(raw: list[str]) -> list[str]:
    """`--lacking` values, each possibly several per line (a YAML block), blank lines dropped."""
    return [l.strip() for v in raw for l in v.splitlines() if l.strip()]


def _self_test() -> int:
    """RED-provable: drop the `t not in SKIP_ALLOWED` clause and the allowed record fails below."""
    allowed = next(iter(SKIP_ALLOWED))
    log = Path(tempfile.mkdtemp(prefix="rivet-skip-census-")) / "skips"
    log.write_text(f"RIVET-SKIP {allowed} — whatever it says\n"
                   "RIVET-SKIP live_x::needs_bq — x: BIGQUERY_TEST_PROJECT / RIVET_TEST_GCS_BUCKET unset\n"
                   "RIVET-SKIP live_x::ran_nothing — pgbouncer-state (:6433) is down\n")
    skips = self_skipped(log)
    assert len(skips) == 3, skips
    assert unexplained(skips, ["BIGQUERY_TEST_PROJECT"]) == {
        "live_x::ran_nothing": "pgbouncer-state (:6433) is down"}, "the unexplained skip must be the ONE named by no list"
    assert set(unexplained(skips, [])) == {"live_x::needs_bq", "live_x::ran_nothing"}
    assert unexplained(skips, _lacking(["BIGQUERY_TEST_PROJECT\n\npgbouncer-state (:6433)\n"])) == {}
    assert unexplained(self_skipped(log.with_name("absent")), []) == {}, "no log is no skip"
    print("self-test ok: a self-skip is explained by SKIP_ALLOWED or a named lacking prerequisite, never silently")
    _verdict_self_test()
    _legs_self_test()
    return 0


def _run_main(argv: list[str]) -> tuple[int, str]:
    """`main(argv)` with its stderr captured: the exit code and what it printed."""
    import contextlib
    import io

    err = io.StringIO()
    with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
        return main(argv), err.getvalue()


def _legs_self_test() -> None:
    """RED-provable: a census over the log of a matrix with a cancelled or failed leg refuses, and names the result."""
    assert legs_refusal("success") is None
    tmp = Path(tempfile.mkdtemp(prefix="rivet-legs-census-"))
    short = tmp / "oracle.log"
    short.write_text(GRADED_LOG + "RIVET-ORACLE-SKIP live_x::s [e] — stdout destination\n")
    skips = tmp / "skips.log"
    skips.write_text("RIVET-SKIP live_x::ran_nothing — pgbouncer-state (:6433) is down\n")
    for result in ("cancelled", "failure", "skipped", ""):
        for argv in (["--verdicts", str(short), "--lane", "ci"], [str(skips)]):
            code, err = _run_main([*argv, "--legs-result", result])
            assert code == 1 and "not `success`" in err, (result, argv, code, err)
            assert "did not grade" not in err and "skipped itself" not in err, (result, argv, err)
            assert (f"`{result}`" in err) or (not result and "`unknown`" in err), (result, err)
    code, err = _run_main(["--verdicts", str(short), "--lane", "ci", "--legs-result", "success"])
    assert code == 1 and "did not grade" in err, "a successful matrix is graded as before"
    code, err = _run_main([str(skips), "--legs-result", "success"])
    assert code == 1 and "skipped itself" in err, (code, err)
    print("self-test ok: a matrix with a cancelled or failed leg is refused by name, not graded")


#: A verdict log of one graded run and one capped run its next run paid.
GRADED_LOG = ("RIVET-ORACLE-PASS live_x::a [e] — grade 12 ms: ok\n"
              "RIVET-ORACLE-DEFERRED live_x::d0 [t] — a bounded run reached --max-events 2\n"
              "RIVET-ORACLE-PASS live_x::d0 [t] — grade 3 ms {}\n")


def _verdict_self_test() -> None:
    """RED-provable: drop a class from `UNGRADED` and its one run below passes; an empty log fails every lane."""
    first = f"RIVET-ORACLE-SKIP live_x::new [e] — grade 1 ms: {FIRST_RUN['SKIP']}, and no earlier source image\n"
    first_part = f"RIVET-ORACLE-PARTIAL live_x::new [e] — grade 1 ms: {FIRST_RUN['PARTIAL']} (no source image)\n"
    skip = "RIVET-ORACLE-SKIP live_x::new [e] — stdout destination\n"
    partial = "RIVET-ORACLE-PARTIAL live_x::new [e] — settle: rows past cursor_high\n"
    for lane in UNGRADED:
        assert verdict_errors(GRADED_LOG, lane) == [], (lane, verdict_errors(GRADED_LOG, lane))
        for line, refused in ((first, True), (first_part, True), (skip, lane == "ci"), (partial, lane == "ci")):
            errs = verdict_errors(GRADED_LOG + line, lane)
            assert len(errs) == refused and all("live_x::new [e]" in e for e in errs), (lane, line, errs)
        assert verdict_errors("", lane) and verdict_errors(GRADED_LOG.replace("PASS", "OFF"), lane)
    fed = f"RIVET-ORACLE-SKIP live_x::bf [recipe] — grade 2 ms: {BACKFILL}, not its own destination\n"
    stream = "RIVET-ORACLE-PASS live_x::bf [recipe_cdc] — grade 9 ms: ok\n"
    assert verdict_errors(GRADED_LOG + fed * 50 + stream, "ci") == [], "a paired backfill SKIP is not an ungraded run"
    assert verdict_counts(GRADED_LOG + fed + stream)["backfill"] == 1
    lone = verdict_errors(GRADED_LOG + fed + fed.replace("live_x::bf", "live_x::other") + stream, "ci")
    assert len(lone) == 1 and "live_x::other [recipe]" in lone[0], lone
    assert unpaired_backfills(fed + "RIVET-ORACLE-PASS live_x::bf [recipe] — ok\n"), "the recipe's own verdict does not pair it"
    rerun = "RIVET-ORACLE-RERUN live_x::a [e] — oracle reader crashed (grade): signal: 11 (SIGSEGV) after 1.0s; read once more\n"
    assert verdict_errors(GRADED_LOG + rerun * RERUN_CEILING, "ci") == [], "a rare reader crash is counted, not failed"
    assert any("RERUN" in e for e in verdict_errors(GRADED_LOG + rerun * (RERUN_CEILING + 1), "ci")), "a crashing reader fails the lane"
    n = verdict_counts(GRADED_LOG + first + skip)
    assert (n["first-run"], n["skip"], n["partial"]) == (1, 1, 0), n
    assert verdict_reasons("RIVET-ORACLE-OFF t [e] — grade-load 41 ms: why 7 {x: 1}") == Counter({"OFF why N": 1})
    assert verdict_reasons("RIVET-ORACLE-PARTIAL t [e] — grade-stdout 9 ms: why") == Counter({"PARTIAL why": 1})
    unpaid = GRADED_LOG.replace("RIVET-ORACLE-PASS live_x::d0 [t]", "RIVET-ORACLE-SKIP live_x::d0 [t]")
    assert unpaid_deferrals(unpaid) == ["live_x::d0 [t]: a capped run deferred its remainder and no later run of the stream was graded"], \
        unpaid_deferrals(unpaid)
    assert any("deferred its remainder" in e for e in verdict_errors(unpaid, "ci")), "an unpaid deferral fails the lane"
    assert unpaid_deferrals("RIVET-ORACLE-DEFERRED a [t] — x\nRIVET-ORACLE-PASS a [u] — y\n"), "another export's verdict pays nothing"
    assert not unpaid_deferrals("RIVET-ORACLE-DEFERRED a [t] — x\nRIVET-ORACLE-PARTIAL a [t] — Mongo: only `_id`\n")
    for unpaying in ("REFUSED a [t] — exit 1: left nothing", "XFAIL a [t] — [a failed run left: observed-schema] known defect: y — z"):
        assert unpaid_deferrals(f"RIVET-ORACLE-DEFERRED a [t] — x\nRIVET-ORACLE-{unpaying}\n"), f"a failed run pays no deferral: {unpaying}"
    refused = ("RIVET-ORACLE-REFUSED t [e_1] — exit 3: left only failure-record x2; destination of `e_1` not compared: why\n"
               "RIVET-ORACLE-UNGRADED t [e] — exit 101: the test injected RIVET_TEST_PANIC_AT=after_part; a crash is graded by the run that resumes it\n")
    assert verdict_reasons(refused) == Counter({
        "REFUSED exit N: left only failure-record xN; destination of `X` not compared: why": 1,
        "UNGRADED exit N: the test injected RIVET_TEST_PANIC_AT=X; a crash is graded by the run that resumes it": 1}), verdict_reasons(refused)
    assert "REFUSED 1" in verdict_report(GRADED_LOG + refused, "ci") and "UNGRADED 1" in verdict_report(GRADED_LOG + refused, "ci")
    from .core import Ledger, Status

    log = Path(tempfile.mkdtemp(prefix="rivet-verdict-census-")) / "oracle.log"
    for body, want in ((GRADED_LOG, Status.PASS), (GRADED_LOG + first, Status.FAIL)):
        log.write_text(body)
        led = Ledger(colour=False)
        verify_oracle_verdict_census(led, log)
        assert [c.status for c in led.cells] == [want], [(c.status, c.detail) for c in led.cells]
    log.write_text("")
    for empty_ok, want in ((False, Status.FAIL), (True, Status.SKIP)):
        led = Ledger(colour=False)
        verify_oracle_verdict_census(led, log, may_be_empty=empty_ok)
        assert [c.status for c in led.cells] == [want], (empty_ok, [(c.status, c.detail) for c in led.cells])
    log.write_text(GRADED_LOG + first)
    led = Ledger(colour=False)
    verify_oracle_verdict_census(led, log, may_be_empty=True)
    assert [c.status for c in led.cells] == [Status.FAIL], "a log that has verdicts is graded even where an empty one is allowed"
    print("self-test ok: the oracle verdict census fails one run not graded in full, and an empty log")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("log", nargs="?", type=Path, help="the RIVET_SKIP_LOG file (default target/rivet-skips.log)")
    ap.add_argument("--lacking", action="append", default=[],
                    help="a prerequisite this lane does not provide; a skip whose reason names it is explained")
    ap.add_argument("--verdicts", type=Path, help="grade this rig oracle verdict log instead of a skip log")
    ap.add_argument("--lane", choices=sorted(UNGRADED), default="ci", help="the lane that wrote the --verdicts log")
    ap.add_argument("--legs-result", help="needs.e2e.result of the matrix that wrote the logs; anything but `success` refuses to grade")
    ap.add_argument("--self-test", action="store_true")
    ns = ap.parse_args(argv)
    if ns.self_test:
        return _self_test()
    if ns.legs_result is not None and (why := legs_refusal(ns.legs_result)):
        print(f"::error::{why}", file=sys.stderr)
        return 1
    if ns.verdicts:
        text = ns.verdicts.read_text() if ns.verdicts.exists() else ""
        print("\n".join(verdict_report(text, ns.lane)))
        errs = verdict_errors(text, ns.lane)
        for e in errs:
            print(f"::error::{e} ({ns.verdicts})", file=sys.stderr)
        return 1 if errs else 0
    log = ns.log or Path("target/rivet-skips.log")
    skips = self_skipped(log)
    for t, why in sorted(skips.items()):
        print(f"SKIP {t} — {why}")
    bad = unexplained(skips, _lacking(ns.lacking))
    for t, why in sorted(bad.items()):
        print(f"::error::{t} skipped itself ({why}) and this lane was to run it: bring its prerequisite "
              "up, or name the one this lane lacks with --lacking", file=sys.stderr)
    print(f"self-skips: {len(skips)} ({log}), unexplained: {len(bad)}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
