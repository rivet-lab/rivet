#!/usr/bin/env python3
"""Run the generated parity corpus of PR #1621: OLD (main's deleted guard tests) against NEW (the head's clippy + ast-grep).

Usage:
  python3 parity/1621/run.py --head <sha> --work <dir> [--repo .] [--jobs 2] [--new-depth N] [--calibrate 20]

OLD: origin/main's offline_suite is built once; a batch plants its cases on a main worktree and runs
  harness_env_hygiene_guard::the_product_adds_no_environment_read_and_no_test_hook_point and
  harness_env_hygiene_guard::harness_env_holds_no_name_the_product_reads_unless_it_is_passed_on_purpose with --exact.
NEW: a batch plants cases of ONE package on a head worktree (bin roots and cfg(test)-only plants in batches of their own,
  because a red lib keeps cargo from checking the targets that depend on it) and runs CI's command with --keep-going,
  cargo clippy --workspace --all-targets --keep-going --message-format=json -- -D warnings
  (features unify exactly as in CI; a bare `-p <pkg>` would drop rivet-core's oracle and every member's testkit), and the
  head's ast-grep rules (the scan of `make lint-ast`) over the planted files. A cfg(test)-only batch leaves the lib green,
  so the workspace command would recheck every dependent; it runs `-p <pkg> --features <the workspace's features of pkg>`
  instead, after unify() has shown that cargo then gives rustc the same features for pkg's lib and lib-test as CI does.
A case is caught only by a diagnostic that names the planted file:line: clippy::disallowed_methods or an ast-grep rule for
NEW, a `file:line:` row of the guard's failure for OLD. A batch holds at most one case per file; batch k of a group is the
k-th case of each of its files; --new-depth N keeps batches k < N. Batches run group by group, so a worktree rechecks
only the crate it plants into.
Each case's fn is found on the head by its signature (git rename followed); one the head no longer has is NEW=unmapped.
In crates/rivet-env the control is written `crate::EnvVar`, since a crate cannot name itself `::rivet_env`.
Verdicts are appended to <work>/state.jsonl, so a rerun resumes; results.jsonl is rewritten from it, sorted by id.
"""

import argparse
import collections
import concurrent.futures
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gen  # noqa: E402

OLD_TESTS = [
    "harness_env_hygiene_guard::the_product_adds_no_environment_read_and_no_test_hook_point",
    "harness_env_hygiene_guard::harness_env_holds_no_name_the_product_reads_unless_it_is_passed_on_purpose",
]
NEW_LINT = "clippy::disallowed_methods"


def sh(cmd, cwd, env=None, check=False):
    """Run cmd and return the CompletedProcess with text output."""
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, check=check)


def load_cases(path):
    """Cases in id order."""
    with open(path, encoding="utf-8") as fh:
        return sorted((json.loads(l) for l in fh if l.strip()), key=lambda c: c["id"])


def plant(text, offset, code):
    """text with code on its own line right after offset, and the 1-based line of the code."""
    return text[:offset] + "\n" + code + "\n" + text[offset:], text.count("\n", 0, offset) + 2


def show(repo, rev, path):
    """A file at rev, or None."""
    r = sh(["git", "show", f"{rev}:{path}"], repo)
    return r.stdout if r.returncode == 0 else None


def live_sites(text):
    """[(sig, body offset)] of the plantable fns of one file, in order."""
    return [(s["sig"], s["body"]) for s in gen.scan_file(text)[0] if not s["test"] and not s["why_skipped"]]


def head_map(repo, base, head, cases):
    """{case id: (head file, head offset)}: the fn with the same signature and occurrence; absent when the head lost it."""
    renames = {}
    out = sh(["git", "diff", "-M", "--name-status", "-z", base, head], repo, check=True).stdout.split("\0")
    i = 0
    while i < len(out) - 1:
        if out[i].startswith("R"):
            renames[out[i + 1]] = out[i + 2]
            i += 3
        else:
            i += 2
    keyed, res = {}, {}
    for f in sorted({c["file"] for c in cases}):
        bt, hf = show(repo, base, f), renames.get(f, f)
        ht = show(repo, head, hf)
        if bt is None or ht is None:
            continue
        occ, at = collections.Counter(), {}
        for sig, off in live_sites(bt):
            at[off] = (sig, occ[sig])
            occ[sig] += 1
        hocc, hat = collections.Counter(), {}
        for sig, off in live_sites(ht):
            hat[(sig, hocc[sig])] = off
            hocc[sig] += 1
        keyed[f] = (hf, at, hat)
    for c in cases:
        if c["file"] in keyed:
            hf, at, hat = keyed[c["file"]]
            k = at.get(c["offset"])
            if k in hat:
                res[c["id"]] = (hf, hat[k])
    return res


def batches(cases, key):
    """[(group, depth, batch)]: at most one case per file, the k-th case of each file in id order."""
    groups = collections.defaultdict(lambda: collections.defaultdict(list))
    for c in cases:
        f, g = key(c)
        groups[g][f].append(c)
    out = []
    for g in sorted(groups):
        files = groups[g]
        for k in range(max(len(v) for v in files.values())):
            out.append((g, k, [files[f][k] for f in sorted(files) if k < len(files[f])]))
    return out


class Tree:
    """A worktree a batch plants into and restores."""

    def __init__(self, path, target=None):
        self.path, self.target, self.orig = path, target, {}

    def apply(self, edits):
        """edits: [(file, offset, code)] -> {file: planted line}."""
        lines = {}
        for f, off, code in edits:
            p = os.path.join(self.path, f)
            if f not in self.orig:
                with open(p, encoding="utf-8", newline="") as fh:
                    self.orig[f] = (fh.read(), os.stat(p).st_mtime_ns)
            new, lines[f] = plant(self.orig[f][0], off, code)
            with open(p, "w", encoding="utf-8", newline="") as fh:
                fh.write(new)
        return lines

    def restore(self):
        """Put back every planted file with its old mtime, so cargo sees the untouched crates as fresh."""
        for f, (t, mtime) in self.orig.items():
            p = os.path.join(self.path, f)
            with open(p, "w", encoding="utf-8", newline="") as fh:
                fh.write(t)
            os.utime(p, ns=(mtime, mtime))
        self.orig = {}


def old_binary(tree):
    """Build main's offline_suite once and return the test executable."""
    r = sh(["cargo", "test", "--test", "offline_suite", "--no-run", "--message-format=json"], tree, check=True)
    for l in r.stdout.splitlines():
        m = json.loads(l)
        if m.get("reason") == "compiler-artifact" and m.get("target", {}).get("name") == "offline_suite" and m.get("executable"):
            return m["executable"]
    raise SystemExit("no offline_suite executable")


def run_old(tree, exe, batch):
    """{case id: caught|missed} for one OLD batch."""
    try:
        lines = tree.apply([(c["file"], c["offset"], c["code"]) for c in batch])
        r = sh([exe, "--exact", *OLD_TESTS, "--test-threads=1"], tree.path)
    finally:
        tree.restore()
    rows = set(re.findall(r"^((?:src|crates)/\S+?:\d+): ", r.stdout + r.stderr, re.M))
    return {c["id"]: "caught" if f"{c['file']}:{lines[c['file']]}" in rows else "missed" for c in batch}


BIN_ROOTS = ("src/main.rs", "src/bin/")


def group_of(c, hf):
    """(cargo package, part) of a case on the head: a red lib stops its bins and, through dev-dependencies, its unit
    tests from being checked, so bin roots and cfg(test)-only plants are batched apart from lib plants."""
    pkg = hf.split("/")[1] if hf.startswith("crates/") else "rivet-cli"
    part = "bin:" + hf if hf.startswith(BIN_ROOTS) else "lib"
    return pkg, part + ("+cfg-test" if c["spelling"].endswith("/cfg-test") else "")


def head_code(c, hf):
    """The planted line as written on the head."""
    return c["code"].replace("::rivet_env::", "crate::") if hf.startswith("crates/rivet-env/") else c["code"]


def clippy_diags(stdout):
    """[(code, level, file, line, message)] of every primary span clippy printed."""
    out = []
    for l in stdout.splitlines():
        try:
            m = json.loads(l)
        except ValueError:
            continue
        if m.get("reason") != "compiler-message":
            continue
        msg = m["message"]
        code = (msg.get("code") or {}).get("code") or ""
        for sp in msg.get("spans", []):
            if sp.get("is_primary"):
                out.append((code, msg.get("level"), sp["file_name"], sp["line_start"], msg["message"]))
    return out


UNIFIED = {}


def rustc_features(tree, pkg, args):
    """{(crate type, test): feature set} of every rustc call cargo makes for pkg's own src/ under `cargo clippy <args> -v`."""
    root = os.path.join(tree.path, "src/lib.rs" if pkg == "rivet-cli" else f"crates/{pkg}/src/lib.rs")
    st = os.stat(root)
    os.utime(root, None)
    env = dict(os.environ, CARGO_TARGET_DIR=tree.target)
    r = sh(["cargo", "clippy", *args, "--all-targets", "-v", "--", "-D", "warnings"], tree.path, env=env)
    os.utime(root, ns=(st.st_atime_ns, st.st_mtime_ns))
    crate = "rivet" if pkg == "rivet-cli" else pkg.replace("-", "_")
    out = {}
    for l in r.stderr.splitlines():
        if "Running" in l and f"--crate-name {crate} " in l:
            src = re.search(r" (\S+\.rs) ", l)
            kind = (src.group(1) if src else "?", "--test" in l.split())
            out[kind] = sorted(set(re.findall(r'feature=\\?"([\w-]+)\\?"', l)))
    return out


def unify(tree, pkgs):
    """For each package, the features CI's workspace build gives its own crate, checked to equal `-p <pkg> --features ...`."""
    for pkg in pkgs:
        ws = rustc_features(tree, pkg, ["--workspace"])
        feats = sorted({f for v in ws.values() for f in v})
        alone = rustc_features(tree, pkg, ["-p", pkg, "--features", ",".join(feats)] if feats else ["-p", pkg])
        if not ws or ws != alone:
            raise SystemExit(f"{pkg}: rustc features differ: workspace {ws} vs -p {alone}")
        UNIFIED[pkg] = feats


def run_new(tree, group, batch, hmap, sg, extra=None):
    """({case id: caught|missed|no-compile}, [unexpected diagnostics]) for one NEW batch."""
    try:
        edits = [(hmap[c["id"]][0], hmap[c["id"]][1], head_code(c, hmap[c["id"]][0])) for c in batch]
        lines = tree.apply(edits)
        env = dict(os.environ, CARGO_TARGET_DIR=tree.target)
        sel = ["--workspace"]
        if extra:
            sel = list(extra)
        elif group[1].endswith("+cfg-test") and group[0] in UNIFIED:
            sel = ["-p", group[0]] + (["--features", ",".join(UNIFIED[group[0]])] if UNIFIED[group[0]] else [])
        r = sh(["cargo", "clippy", *sel, "--all-targets", "--keep-going", "--message-format=json", "--", "-D", "warnings"],
               tree.path, env=env)
        diags = clippy_diags(r.stdout)
        r2 = sh([sg, "scan", "--json=stream", *sorted(lines)], tree.path)
    finally:
        tree.restore()
    planted = {(f, l) for f, l in lines.items()}
    hits, broken, stray = set(), {}, []
    for code, level, f, l, msg in diags:
        if code == NEW_LINT:
            hits.add((f, l))
        elif level == "error" and not code.startswith("clippy::"):
            if (f, l) in planted:
                broken[(f, l)] = code or msg[:60]
            else:
                stray.append(f"{f}:{l} {code} {msg[:120]}")
    for l in r2.stdout.splitlines():
        try:
            m = json.loads(l)
        except ValueError:
            continue
        hits.add((m["file"], m["range"]["start"]["line"] + 1))
    out = {}
    for c in batch:
        at = (hmap[c["id"]][0], lines[hmap[c["id"]][0]])
        out[c["id"]] = "caught" if at in hits else (f"no-compile:{broken[at]}" if at in broken else "missed")
    if r.returncode != 0 and not hits and not broken and not stray:
        stray.append("clippy failed with no diagnostic: " + r.stderr[-300:])
    return out, stray


def single_new(tree, c, hmap, sg):
    """NEW for one case alone, by CI's own commands: cargo clippy --workspace --all-targets -- -D warnings; make lint-ast."""
    f, off = hmap[c["id"]]
    try:
        line = tree.apply([(f, off, head_code(c, f))])[f]
        env = dict(os.environ, CARGO_TARGET_DIR=tree.target)
        r = sh(["cargo", "clippy", "--workspace", "--all-targets", "--message-format=json", "--", "-D", "warnings"], tree.path, env=env)
        hit = any(code == NEW_LINT and (df, dl) == (f, line) for code, _, df, dl, _ in clippy_diags(r.stdout))
        r2 = sh(["make", "lint-ast", f"AST_GREP={sg}"], tree.path)
        hit |= bool(re.search(rf"{re.escape(f)}:{line}:", r2.stdout + r2.stderr))
    finally:
        tree.restore()
    return "caught" if hit else "missed"


def main():
    """Run the corpus and write results.jsonl."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=".")
    ap.add_argument("--base", default="origin/main")
    ap.add_argument("--head", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--cases", default="parity/1621/cases.jsonl")
    ap.add_argument("--out", default="parity/1621/results.jsonl")
    ap.add_argument("--jobs", type=int, default=2)
    ap.add_argument("--new-depth", type=int, default=None)
    ap.add_argument("--calibrate", type=int, default=0)
    ap.add_argument("--skip-old", action="store_true")
    ap.add_argument("--recheck-old-only", action="store_true",
                    help="after the run: every OLD-ONLY case again under CI's second clippy step "
                         "(--no-default-features --features jemalloc); prints one line per case, results.jsonl unchanged")
    a = ap.parse_args()
    t0 = time.time()
    repo = os.path.abspath(a.repo)
    work = os.path.abspath(a.work)
    base = sh(["git", "rev-parse", a.base], repo, check=True).stdout.strip()
    head = sh(["git", "rev-parse", a.head], repo, check=True).stdout.strip()
    trees = {"old": os.path.join(work, "old")}
    for j in range(a.jobs):
        trees[f"new{j}"] = os.path.join(work, "new" if j == 0 else f"new{j}")
    for name, path in trees.items():
        rev = base if name == "old" else head
        if not os.path.isdir(path):
            sh(["git", "worktree", "add", "--detach", path, rev], repo, check=True)
        sh(["git", "checkout", "--detach", "-f", rev], path, check=True)
        sh(["git", "reset", "--hard", "-q"], path, check=True)
    sg = os.path.join(work, "tools", "ast-grep")
    if not os.path.exists(sg):
        sh(["python3", "dev/pytools/lint_tools.py", "install", os.path.join(work, "tools"), "ast-grep"], trees["new0"], check=True)
    cases = load_cases(a.cases)
    hmap = head_map(repo, base, head, cases)
    news = [Tree(trees[f"new{j}"], os.path.join(trees[f"new{j}"], "target")) for j in range(a.jobs)]
    for t in news:
        r = sh(["cargo", "clippy", "--workspace", "--all-targets", "--message-format=json", "--", "-D", "warnings"], t.path,
               env=dict(os.environ, CARGO_TARGET_DIR=t.target))
        if r.returncode != 0:
            raise SystemExit("NEW baseline (the head unchanged) is red:\n" + r.stderr[-3000:])
    old = Tree(trees["old"])
    exe = old_binary(old.path)
    base_old = sh([exe, "--exact", *OLD_TESTS, "--test-threads=1"], old.path)
    if base_old.returncode != 0:
        raise SystemExit("OLD baseline (main unchanged) is red:\n" + base_old.stdout[-3000:])
    print(json.dumps({"baseline": {"OLD": "green", "NEW": "green"}, "base": base, "head": head,
                      "cases": len(cases), "mapped": len(hmap)}), flush=True)
    if a.calibrate:
        calibrate(a.calibrate, cases, hmap, old, exe, news[0], sg)
        print(f"wall {time.time() - t0:.0f}s")
        return

    state_path = os.path.join(work, "state.jsonl")
    done = {}
    if os.path.exists(state_path):
        with open(state_path, encoding="utf-8") as fh:
            for l in fh:
                d = json.loads(l)
                done[(d["side"], d["id"])] = d["v"]
    lock = threading.Lock()
    st = open(state_path, "a", encoding="utf-8")

    def record(side, res):
        """Persist one batch's verdicts so a rerun resumes."""
        with lock:
            for k in sorted(res):
                done[(side, k)] = res[k]
                st.write(json.dumps({"side": side, "id": k, "v": res[k]}, sort_keys=True) + "\n")
            st.flush()

    def old_worker():
        """Every OLD batch, in order."""
        for _, _, b in batches([c for c in cases if ("old", c["id"]) not in done], lambda c: (c["file"], "all")):
            record("old", run_old(old, exe, b))

    unify(news[0], sorted({group_of(c, hmap[c["id"]][0])[0] for c in cases if c["id"] in hmap}))
    print(json.dumps({"unified_features": UNIFIED}, sort_keys=True), flush=True)
    todo = [c for c in cases if c["id"] in hmap]
    plan = batches(todo, lambda c: (hmap[c["id"]][0], group_of(c, hmap[c["id"]][0])))
    if a.new_depth is not None:
        plan = [p for p in plan if p[1] < a.new_depth]
    plan.sort(key=lambda p: (p[0], p[1]))
    plan = [(g, k, [c for c in b if ("new", c["id"]) not in done]) for g, k, b in plan]
    plan = [p for p in plan if p[2]]
    queue = collections.deque(plan)
    strays = open(os.path.join(work, "stray.log"), "a", encoding="utf-8")

    def new_worker(tree):
        """Take NEW batches until none is left; a batch with an unexpected error is rerun case by case."""
        while True:
            with lock:
                if not queue:
                    return
                g, k, b = queue.popleft()
            res, stray = run_new(tree, g, b, hmap, sg)
            if stray:
                with lock:
                    strays.write(json.dumps({"group": g, "depth": k, "stray": stray[:20]}) + "\n")
                    strays.flush()
                res = {}
                for c in b:
                    one, _ = run_new(tree, g, [c], hmap, sg)
                    res.update(one)
            record("new", res)
            with lock:
                print(f"{time.time() - t0:7.0f}s new {g} depth {k} cases {len(b)} left {len(queue)}", flush=True)

    with concurrent.futures.ThreadPoolExecutor(max_workers=1 + len(news)) as ex:
        futs = [] if a.skip_old else [ex.submit(old_worker)]
        futs += [ex.submit(new_worker, t) for t in news]
        for f in futs:
            f.result()
    write_results(a.out, cases, hmap, done)
    if a.recheck_old_only:
        recheck(cases, hmap, done, news, sg)
    print(f"wall {time.time() - t0:.0f}s")


JEMALLOC = ["--no-default-features", "--features", "jemalloc"]


def recheck(cases, hmap, done, news, sg):
    """Each OLD-ONLY case under CI's `cargo clippy --all-targets --no-default-features --features jemalloc -- -D warnings`."""
    oo = [c for c in cases if done.get(("old", c["id"])) == "caught" and done.get(("new", c["id"])) == "missed"]
    queue = collections.deque(batches(oo, lambda c: (hmap[c["id"]][0], group_of(c, hmap[c["id"]][0]))))
    lock, out = threading.Lock(), {}

    def worker(tree):
        """Take recheck batches until none is left."""
        while True:
            with lock:
                if not queue:
                    return
                g, _, b = queue.popleft()
            res, stray = run_new(tree, g, b, hmap, sg, extra=JEMALLOC)
            if stray:
                res = {}
                for c in b:
                    res.update(run_new(tree, g, [c], hmap, sg, extra=JEMALLOC)[0])
            with lock:
                out.update(res)

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(news)) as ex:
        for f in [ex.submit(worker, t) for t in news]:
            f.result()
    for k in sorted(out):
        print(json.dumps({"id": k, "NEW_jemalloc_step": out[k]}, sort_keys=True))


def write_results(path, cases, hmap, done):
    """results.jsonl: one row per case, sorted by id, nothing time- or machine-dependent."""
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for c in cases:
            new = done.get(("new", c["id"]), "not-run") if c["id"] in hmap else "unmapped"
            row = {"id": c["id"], "file": c["file"], "line": c["line"], "spelling": c["spelling"],
                   "OLD": done.get(("old", c["id"]), "not-run"), "NEW": new}
            fh.write(json.dumps(row, sort_keys=True) + "\n")
    with open(path, "rb") as fh:
        print("results.jsonl sha256", hashlib.sha256(fh.read()).hexdigest())


def calibrate(n, cases, hmap, old, exe, new, sg):
    """n cases in n distinct files, spread over the corpus: each alone by CI's commands, then all n batched as run.py does."""
    pick, seen = [], set()
    stride = max(1, len(cases) // n)
    for c in cases[7::stride]:
        if c["file"] not in seen and c["id"] in hmap:
            pick.append(c)
            seen.add(c["file"])
        if len(pick) == n:
            break
    single = {c["id"]: (run_old(old, exe, [c])[c["id"]], single_new(new, c, hmap, sg)) for c in pick}
    bo = run_old(old, exe, pick)
    bn = {}
    by_pkg = collections.defaultdict(list)
    for c in pick:
        by_pkg[group_of(c, hmap[c["id"]][0])].append(c)
    for g in sorted(by_pkg):
        bn.update(run_new(new, g, by_pkg[g], hmap, sg)[0])
    for c in pick:
        s, b = list(single[c["id"]]), [bo[c["id"]], bn[c["id"]]]
        print(json.dumps({"id": c["id"], "file": c["file"], "single": s, "batched": b, "same": s == b}, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
