"""Grade every generated case of PR #1618 under the OLD guards and the NEW clippy/ast-grep gate; write results.jsonl."""
import argparse
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import threading
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
OLD_TESTS = [
    "error_code_ratchet::uncoded_bails_only_shrink",
    "secret_expose_ratchet::a_zeroized_text_credential_is_a_secret_everywhere_outside_its_module",
    "harness_env_hygiene_guard::no_live_or_common_test_sets_process_env",
    "harness_env_hygiene_guard::no_lib_test_sets_the_state_url_for_the_process",
]
OLD_SELF_TESTS = [
    "error_code_ratchet::the_counter_sees_a_bare_bail_and_not_a_coded_one",
    "error_code_ratchet::the_counter_sees_every_uncoded_form_and_only_product_code",
    "error_code_ratchet::literals_and_comments_hide_nothing_and_count_nothing",
]
GUARD_TEST = {"G1": OLD_TESTS[0], "G2": OLD_TESTS[1], "G3": OLD_TESTS[2], "G4": OLD_TESTS[3]}
G5_RULE = "catch_unwind in src/"
CLIPPY = ["cargo", "clippy", "--workspace", "--all-targets", "--message-format=json", "--", "-D", "warnings"]
OLD_OPT = "profile.dev.package.rivet-cli.opt-level=3"
HARD = re.compile(r"^E\d{4}$")


def log(*a):
    """Progress line on stderr."""
    print(*a, file=sys.stderr, flush=True)


def sh(cmd, cwd, env=None, check=True):
    """Run cmd in cwd and return the completed process with text output."""
    p = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise SystemExit(f"{' '.join(cmd)} in {cwd} failed ({p.returncode}):\n{p.stderr[-4000:]}")
    return p


def git(repo, *args):
    """Stdout of git in repo."""
    return sh(["git", "-C", repo, *args], cwd=repo).stdout


def worktree(repo, path, sha):
    """A clean detached worktree of sha at path."""
    if not os.path.isdir(path):
        git(repo, "worktree", "add", "--detach", path, sha)
    if git(path, "rev-parse", "HEAD").strip() != sha:
        git(path, "checkout", "--detach", "-q", sha)
    if git(path, "status", "--porcelain", "--untracked-files=no").strip():
        raise SystemExit(f"{path} is not clean")
    return path


class Planter:
    """Applies the plants of a set of cases to a tree and restores it."""

    def __init__(self, tree, offset_key):
        """A planter for tree using each case's offset_key ("old_offset" or "new_offset")."""
        self.tree, self.key, self.saved = tree, offset_key, {}

    def apply(self, cases):
        """Plant cases; return {id: (file, first, last, facade_file, facade_first, facade_last)}."""
        by_file = {}
        for c in cases:
            by_file.setdefault(c["file"], []).append((c[self.key], c["plant"], c["id"], "plant"))
            if c["facade"]:
                by_file.setdefault(c["facade"]["file"], []).append((None, c["facade"]["text"], c["id"], "facade"))
        ranges = {}
        for f, ins in by_file.items():
            path = os.path.join(self.tree, f)
            with open(path, encoding="utf-8", newline="") as fh:
                text = fh.read()
            self.saved.setdefault(f, text)
            ins.sort(key=lambda x: (len(text) if x[0] is None else x[0], x[3] == "facade", x[2]))
            out, pos, line = [], 0, 1
            for off, t, cid, kind in ins:
                off = len(text) if off is None else off
                seg = text[pos:off]
                out.append(seg)
                line += seg.count("\n")
                first = line + (1 if t.startswith("\n") else 0)
                last = line + t.count("\n")
                ranges.setdefault(cid, {})[kind] = (f, first, last)
                out.append(t)
                line += t.count("\n")
                pos = off
            out.append(text[pos:])
            with open(path, "w", encoding="utf-8", newline="") as fh:
                fh.write("".join(out))
        return ranges

    def restore(self):
        """Write back every file this planter changed."""
        for f, text in self.saved.items():
            with open(os.path.join(self.tree, f), "w", encoding="utf-8", newline="") as fh:
                fh.write(text)
        self.saved = {}


def old_binary(tree, env):
    """Build the OLD offline suite once and return its executable."""
    p = sh(["cargo", "test", "--test", "offline_suite", "--no-run", "--message-format=json", "--config", OLD_OPT], cwd=tree, env=env)
    exe = None
    for line in p.stdout.splitlines():
        if line.startswith("{"):
            m = json.loads(line)
            if m.get("reason") == "compiler-artifact" and m.get("target", {}).get("name") == "offline_suite" and m.get("executable"):
                exe = m["executable"]
    if not exe:
        raise SystemExit("no offline_suite executable")
    return exe


def run_old_tests(exe, tree, tests):
    """{test: (passed, output)} for the exact tests."""
    p = subprocess.run([exe, "--exact", "--test-threads", "4", *tests], cwd=tree, capture_output=True, text=True)
    out = {}
    for t in tests:
        m = re.search(rf"^test {re.escape(t)} \.\.\. (ok|FAILED)$", p.stdout, re.M)
        if not m:
            raise SystemExit(f"{t} did not run:\n{p.stdout[-2000:]}{p.stderr[-2000:]}")
        out[t] = m.group(1) == "ok"
    return out, p.stdout


def load_pr_ready(tree):
    """The OLD tree's pr_ready module."""
    sys.path.insert(0, os.path.join(tree, "dev", "pytools"))
    spec = importlib.util.spec_from_file_location("pr_ready_old", os.path.join(tree, "dev", "pytools", "pr_ready.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def g5(pr, tree):
    """The OLD catch_unwind added-line refusals of the tree's working diff."""
    diff = subprocess.run(["git", *pr.DIFF], cwd=tree, capture_output=True).stdout.decode("utf-8", "replace")
    return sorted(v for v in pr.added_line_violations(diff) if G5_RULE in v)


def grade_old(cases, tree, exe, pr):
    """{id: {"old": bool, "old_failed": [...], "old_names_file": bool}} graded one case at a time."""
    base, _ = run_old_tests(exe, tree, OLD_TESTS + OLD_SELF_TESTS)
    if not all(base.values()) or g5(pr, tree):
        raise SystemExit(f"OLD control is not green: {base}")
    res, pl = {}, Planter(tree, "old_offset")
    t0 = time.time()
    for i, c in enumerate(cases):
        pl.apply([c])
        try:
            got, out = run_old_tests(exe, tree, OLD_TESTS)
            v5 = g5(pr, tree)
        finally:
            pl.restore()
        failed = sorted([g for g, t in GUARD_TEST.items() if not got[t]] + (["G5"] if v5 else []))
        named = c["file"] in out or any(v.startswith(c["file"] + ":") for v in v5)
        res[c["id"]] = {"old": c["guard"] in failed, "old_failed": failed, "old_names_file": named}
        if i % 500 == 0 or i == len(cases) - 1:
            log(f"OLD {i + 1}/{len(cases)} {time.time() - t0:.0f}s")
    return res


def clippy(tree, env, keep_going=False):
    """Every diagnostic of one NEW clippy run: (level, code, file, line_lo, line_hi, message)."""
    cmd = CLIPPY[:2] + ["--keep-going"] + CLIPPY[2:] if keep_going else CLIPPY
    p = subprocess.run(cmd, cwd=tree, env=env, capture_output=True, text=True)
    diags = []
    for line in p.stdout.splitlines():
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        if m.get("reason") != "compiler-message":
            continue
        d = m["message"]
        code = (d.get("code") or {}).get("code")
        locs = set()

        def walk(sp):
            """Add a span and every macro call site it expands from."""
            locs.add((sp["file_name"], sp["line_start"], sp["line_end"]))
            if sp.get("expansion"):
                walk(sp["expansion"]["span"])
        for sp in d.get("spans", []):
            walk(sp)
        for f, lo, hi in sorted(locs):
            diags.append((d["level"], code, f, lo, hi, d["message"][:160]))
    return p.returncode, diags


def at(ranges, f, lo, hi):
    """Case ids whose planted range in f overlaps lines lo..hi."""
    return [cid for cid, r in ranges.items() for kind in ("plant", "facade") if kind in r and r[kind][0] == f and lo <= r[kind][2] and hi >= r[kind][1]]


def grade_new_batch(cases, tree, env, keep_going=False):
    """{id: new verdict} for cases planted together, one tree run per crate and per cfg(test) or not (a lint error in a lib stops every unit that depends on it, its lib-test included)."""
    res = {}
    for key in sorted({(c["crate_root"], c["spelling"] == "cfg_test") for c in cases}):
        res.update(grade_new_crate([c for c in cases if (c["crate_root"], c["spelling"] == "cfg_test") == key], tree, env, keep_going))
    return res


def grade_new_crate(cases, tree, env, keep_going):
    """{id: new verdict} for cases of one crate planted together; a case that does not compile is graded by its hard error."""
    res, todo = {}, list(cases)
    while todo:
        pl = Planter(tree, "new_offset")
        ranges = pl.apply(todo)
        try:
            rc, diags = clippy(tree, env, keep_going)
        finally:
            pl.restore()
        hard = {}
        stray = []
        for lvl, code, f, lo, hi, msg in diags:
            if lvl == "error" and (code is None or HARD.match(code)) and not msg.startswith(("aborting", "could not compile")):
                ids = at(ranges, f, lo, hi)
                if code is None and not f:
                    continue
                for cid in ids:
                    hard.setdefault(cid, set()).add(code or msg)
                if not ids:
                    stray.append((f, lo, code, msg))
        if stray and not hard:
            raise SystemExit(f"NEW tree has errors no case owns: {stray[:5]}")
        if hard:
            log(f"NEW batch of {len(todo)} in {todo[0]['crate_root']}: {len(hard)} cases do not compile, rerun without them")
            for cid, codes in hard.items():
                res[cid] = {"new": False, "new_hard": sorted(codes), "new_lints": []}
            todo = [c for c in todo if c["id"] not in hard]
            continue
        for c in todo:
            lints = sorted({code for lvl, code, f, lo, hi, msg in diags if code and c["id"] in at({c["id"]: ranges[c["id"]]}, f, lo, hi)})
            pr = ranges[c["id"]]["plant"]
            hit = any(code == c["lint"] and f == pr[0] and lo <= pr[2] and hi >= pr[1] for lvl, code, f, lo, hi, msg in diags if lvl == "error")
            res[c["id"]] = {"new": hit, "new_hard": [], "new_lints": lints}
        todo = []
    return res


def lint_ast(tree):
    """rc and first output line of `make lint-ast` on the NEW tree."""
    p = subprocess.run(["make", "lint-ast"], cwd=tree, capture_output=True, text=True)
    first = (p.stdout + p.stderr).strip().splitlines()
    return p.returncode, first[0] if first else ""


def classify(o, n):
    """SUMMARY bucket of an OLD/NEW verdict pair."""
    return {(True, True): "both", (True, False): "OLD-ONLY", (False, True): "NEW-ONLY", (False, False): "neither"}[(o, n)]


def main():
    """Generate, grade OLD and NEW, calibrate batching, write results.jsonl and a summary."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--old", required=True)
    ap.add_argument("--new", required=True)
    ap.add_argument("--work", default=os.path.join(os.environ.get("TMPDIR", "/tmp"), "parity-1618"))
    ap.add_argument("--old-tree")
    ap.add_argument("--new-tree")
    ap.add_argument("--calibrate", type=int, default=20)
    ap.add_argument("--only", help="comma list of case ids (debug)")
    a = ap.parse_args()
    t_start = time.time()
    repo = sh(["git", "rev-parse", "--show-toplevel"], cwd=HERE).stdout.strip()
    old = git(repo, "rev-parse", a.old + "^{commit}").strip()
    new = git(repo, "rev-parse", a.new + "^{commit}").strip()
    os.makedirs(a.work, exist_ok=True)
    gen_out = os.path.join(a.work, "cases.jsonl")
    sh([sys.executable, "-I", os.path.join(HERE, "gen.py"), "--repo", repo, "--old", old, "--new", new, "--out", gen_out], cwd=repo)
    committed = os.path.join(HERE, "cases.jsonl")
    with open(gen_out, "rb") as fh:
        gen_bytes = fh.read()
    if os.path.exists(committed):
        with open(committed, "rb") as fh:
            log("cases.jsonl regenerated byte-identical" if fh.read() == gen_bytes else "WARNING: regenerated cases differ from the committed cases.jsonl")
    rows = [json.loads(x) for x in gen_bytes.decode().splitlines()]
    cases = sorted((r for r in rows if r["kind"] in ("case", "control")), key=lambda r: r["id"])
    if a.only:
        keep = set(a.only.split(","))
        cases = [c for c in cases if c["id"] in keep]
    old_tree = worktree(repo, a.old_tree or os.path.join(a.work, "old"), old)
    new_tree = worktree(repo, a.new_tree or os.path.join(a.work, "new"), new)
    env = dict(os.environ)

    log("OLD: build the deleted guard tests once")
    exe = old_binary(old_tree, env)
    pr = load_pr_ready(old_tree)
    old_res = {}
    old_thread = threading.Thread(target=lambda: old_res.update(grade_old(cases, old_tree, exe, pr)), daemon=True)
    old_thread.start()

    log("NEW: control (real tree unchanged)")
    rc, diags = clippy(new_tree, env)
    errs = [d for d in diags if d[0] == "error"]
    if rc != 0 or errs:
        raise SystemExit(f"NEW control is not green: rc={rc} {errs[:5]}")
    ast_rc, ast_line = lint_ast(new_tree)
    log(f"NEW: make lint-ast rc={ast_rc}: {ast_line}")

    real = [c for c in cases if c["kind"] == "case" and not c["new_dep_missing"]]
    step = max(1, len(real) // max(1, a.calibrate))
    cal = real[::step][: a.calibrate]
    single = {}
    for c in cal:
        single.update(grade_new_batch([c], new_tree, env))
    batched = grade_new_batch(cal, new_tree, env)
    calib = [{"id": c["id"], "single": single[c["id"]]["new"], "batched": batched[c["id"]]["new"]} for c in cal]
    same = all(x["single"] == x["batched"] for x in calib)
    log(f"calibration: {sum(x['single'] == x['batched'] for x in calib)}/{len(calib)} identical")
    if not same:
        raise SystemExit(f"batching changes verdicts: {calib}")

    new_res = {}
    missing = [c for c in cases if c["new_dep_missing"]]
    if missing:
        new_res.update(grade_new_batch(missing, new_tree, env))
    new_res.update(grade_new_batch([c for c in cases if not c["new_dep_missing"]], new_tree, env))
    old_thread.join()
    if len(old_res) != len(cases):
        raise SystemExit("OLD grading did not finish")
    for x in calib:
        x["full_batch"] = new_res[x["id"]]["new"]
    if any(x["full_batch"] != x["single"] for x in calib):
        raise SystemExit(f"the full batch changes a calibrated verdict: {calib}")
    for t in (old_tree, new_tree):
        if git(t, "status", "--porcelain", "--untracked-files=no").strip():
            raise SystemExit(f"{t} left dirty")

    results = [{
        "id": "t00000", "kind": "tree_control", "file": None, "line": None, "item": None, "spelling": None,
        "OLD": False, "NEW": False, "class": "green-on-both",
    }]
    for c in cases:
        o, n = old_res[c["id"]], new_res[c["id"]]
        r = {
            "id": c["id"], "kind": c["kind"], "file": c["file"], "line": c["old_line"], "new_line": c["new_line"],
            "fn": c["fn"], "item": c["item"], "spelling": c["spelling"], "guard": c["guard"], "lint": c["lint"],
            "OLD": o["old"], "old_failed": o["old_failed"], "old_names_file": o["old_names_file"],
            "NEW": n["new"], "new_hard": n["new_hard"], "new_lints": n["new_lints"],
            "module_status": c["module_status"], "fn_cfg": c["fn_cfg"],
        }
        r["class"] = classify(o["old"], n["new"]) if c["kind"] == "case" else ("flagged-by:" + "+".join(x for x, v in (("OLD", o["old"]), ("NEW", n["new"])) if v) if (o["old"] or n["new"]) else "allowed-by-both")
        results.append(r)
    results.sort(key=lambda r: r["id"])
    body = "".join(json.dumps(r, sort_keys=True, ensure_ascii=True) + "\n" for r in results).encode()
    out = os.path.join(HERE, "results.jsonl")
    with open(out, "wb") as fh:
        fh.write(body)
    summary = {
        "old": old, "new": new, "lint_ast": {"rc": ast_rc, "first_line": ast_line}, "calibration": calib,
        "classes": dict(Counter(r["class"] for r in results)), "sha256": hashlib.sha256(body).hexdigest(),
        "wall_seconds": round(time.time() - t_start),
    }
    with open(os.path.join(a.work, "summary.json"), "w") as fh:
        json.dump(summary, fh, indent=1, sort_keys=True)
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
