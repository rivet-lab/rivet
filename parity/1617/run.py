"""Run the #1617 parity corpus: each case planted alone in an OLD tree and a NEW tree, then restored.

Usage: python3 -I parity/1617/run.py --old <sha> --new <sha> [--work DIR] [--ast-grep PATH]

OLD = the test engine_interface_ratchets::source_trait_defaults_are_each_listed of --old, built once
(cargo test --test offline_suite --no-run) and run --exact. NEW = `make lint-ast` of --new, red only
when it fails with rule id no-trait-default-body. Neither check compiles the mutated file.
Writes parity/1617/results.jsonl (sorted by id, byte-stable) and prints the summary to stdout.
"""

import argparse
import difflib
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
OLD_TEST = "engine_interface_ratchets::source_trait_defaults_are_each_listed"
RULE = "no-trait-default-body"
CTX_STEPS = (0, 40, 120, 400)


def sh(args, cwd, env=None, timeout=900):
    """Run a command and return (rc, combined output)."""
    p = subprocess.run(args, cwd=cwd, env=env, capture_output=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).decode("utf-8", "replace")


def git(cwd, *args):
    """Run git and return stripped stdout, failing loudly."""
    return subprocess.run(["git", "-C", cwd, *args], check=True, capture_output=True).stdout.decode().strip()


def worktree(path, sha):
    """A clean detached worktree of `sha` at `path`."""
    if not os.path.isdir(path):
        git(REPO, "worktree", "add", "-q", "--detach", path, sha)
    if git(path, "rev-parse", "HEAD") != git(REPO, "rev-parse", sha):
        sys.exit(f"run.py: {path} is not at {sha}")
    if git(path, "status", "--porcelain"):
        sys.exit(f"run.py: {path} is not clean")
    return path


def build_old(tree, target):
    """The offline_suite test binary of the OLD tree, built once."""
    env = dict(os.environ, CARGO_TARGET_DIR=target)
    p = subprocess.run(["cargo", "test", "--test", "offline_suite", "--no-run", "--message-format=json"],
                       cwd=tree, env=env, capture_output=True)
    if p.returncode:
        sys.exit("run.py: OLD build failed\n" + p.stderr.decode()[-4000:])
    for line in p.stdout.decode().splitlines():
        try:
            m = json.loads(line)
        except ValueError:
            continue
        if m.get("reason") == "compiler-artifact" and m.get("target", {}).get("name") == "offline_suite" \
                and m.get("executable"):
            return m["executable"]
    sys.exit("run.py: OLD build produced no offline_suite executable")


def ast_grep(work, given):
    """The pinned ast-grep CI installs, or the one given."""
    if given:
        return given
    dest = os.path.join(work, "ast-grep")
    exe = os.path.join(dest, "ast-grep")
    if not os.path.exists(exe):
        rc, out = sh(["python3", "dev/pytools/lint_tools.py", "install", dest, "ast-grep"], cwd=REPO)
        if rc:
            sys.exit("run.py: ast-grep install failed\n" + out)
    return exe


def plant_text(text, case, exact):
    """The file text with the case's edit applied, and how it was placed; None when the site is gone."""
    e = case["edit"]
    if e is None:
        return text, "unchanged"
    if e["op"] == "append":
        return text + e["new"], "append"
    if exact:
        at = e["at"]
        if text[at:at + len(e["old"])] != e["old"]:
            sys.exit(f"run.py: {case['id']}: base text moved")
        return text[:at] + e["new"] + text[at + len(e["old"]):], "offset"
    for k in CTX_STEPS:
        pre = case["ctx"][len(case["ctx"]) - k:] if k else ""
        pat = pre + e["old"]
        if text.count(pat) == 1:
            at = text.index(pat) + len(pre)
            return text[:at] + e["new"] + text[at + len(e["old"]):], f"anchor{k}"
    return None, "unplanted"


def judge_old(rc, out):
    """OLD's verdict from the test binary's output."""
    if f"test {OLD_TEST} ... ok" in out and rc == 0:
        return "green"
    if f"test {OLD_TEST} ... FAILED" in out:
        return "red-parse" if "syn cannot parse it" in out else "red"
    return "error"


def judge_new(rc, out):
    """NEW's verdict from make lint-ast."""
    if rc == 0:
        return "green"
    if f"error[{RULE}]" in out:
        return "red"
    return "error"


def run_case(tree, case, check, cache):
    """Plant the case in `tree`, run `check`, restore the file; verdicts cached by planted bytes."""
    path = os.path.join(tree, case["file"])
    if not os.path.exists(path):
        return "unplanted", "missing"
    with open(path, "rb") as f:
        orig = f.read()
    text = orig.decode("utf-8")
    exact = hashlib.sha256(orig).hexdigest() == case["file_sha256"]
    new, how = plant_text(text, case, exact)
    if new is None:
        return "unplanted", how
    key = hashlib.sha256((case["file"] + "\0" + new).encode()).hexdigest() if new != text else "base"
    if key in cache:
        return cache[key], how
    try:
        with open(path, "wb") as f:
            f.write(new.encode("utf-8"))
        verdict = check()
    finally:
        with open(path, "wb") as f:
            f.write(orig)
    if git(tree, "status", "--porcelain"):
        sys.exit(f"run.py: {tree} not restored after {case['id']}")
    cache[key] = verdict
    return verdict, how


def summarize(results, cases):
    """The summary text: counts, OLD-ONLY diffs, neither ids, NEW-ONLY by kind, controls."""
    by_id = {c["id"]: c for c in cases}
    muts = [r for r in results if not r["kind"].startswith("control.")]
    ctrl = [r for r in results if r["kind"].startswith("control.")]

    def red(v):
        return v.startswith("red")

    bucket = {}
    for r in muts:
        if r["OLD"] in ("error", "unplanted") or r["NEW"] in ("error", "unplanted"):
            b = "invalid"
        elif red(r["OLD"]) and red(r["NEW"]):
            b = "both"
        elif red(r["OLD"]):
            b = "OLD-ONLY"
        elif red(r["NEW"]):
            b = "NEW-ONLY"
        else:
            b = "neither"
        bucket.setdefault(b, []).append(r)
    kinds = sorted({r["kind"] for r in results})
    lines = ["kind counts: " + ", ".join(f"{k}={sum(r['kind'] == k for r in results)}" for k in kinds)]
    lines.append("SUMMARY " + " ".join(f"{b}={len(bucket.get(b, []))}"
                                         for b in ("both", "OLD-ONLY", "NEW-ONLY", "neither", "invalid")))
    for b in ("both", "OLD-ONLY", "NEW-ONLY", "neither"):
        per = {}
        for r in bucket.get(b, []):
            per[r["kind"]] = per.get(r["kind"], 0) + 1
        lines.append(f"{b} by kind: " + ", ".join(f"{k}={v}" for k, v in sorted(per.items())))
    per = {}
    for r in ctrl:
        per.setdefault((r["kind"], r["class"], r["OLD"], r["NEW"]), 0)
        per[(r["kind"], r["class"], r["OLD"], r["NEW"])] += 1
    for k, v in sorted(per.items()):
        lines.append(f"control {k[0]} class={k[1]} OLD={k[2]} NEW={k[3]}: {v}")
    lines.append("OLD red-parse: " + str(sum(r["OLD"] == "red-parse" for r in results)))
    lines.append("")
    for b in ("OLD-ONLY", "neither", "invalid"):
        for r in bucket.get(b, []):
            c = by_id[r["id"]]
            lines.append(f"{b} {r['id']} kind={r['kind']} class={r['class']} OLD={r['OLD']} NEW={r['NEW']}")
            if b == "OLD-ONLY" and c["edit"]:
                lines.append(diff_of(c))
    return "\n".join(lines)


def diff_of(case):
    """A unified diff of the case's edit against the OLD file text."""
    full = subprocess.run(["git", "-C", REPO, "show", f"{OLD_SHA}:{case['file']}"], check=True,
                          capture_output=True).stdout.decode("utf-8")
    new, _ = plant_text(full, case, True)
    return "".join(difflib.unified_diff(full.splitlines(True), new.splitlines(True),
                                        f"a/{case['file']}", f"b/{case['file']}", n=2))


OLD_SHA = None


def main():
    """Regenerate and check the corpus, run every case on both trees, write results.jsonl."""
    global OLD_SHA
    ap = argparse.ArgumentParser()
    ap.add_argument("--old", required=True)
    ap.add_argument("--new", required=True)
    ap.add_argument("--work", default=os.path.join(tempfile.gettempdir(), "parity-1617"))
    ap.add_argument("--ast-grep", default="")
    ap.add_argument("--summary-only", action="store_true")
    a = ap.parse_args()
    OLD_SHA = git(REPO, "rev-parse", a.old)
    new_sha = git(REPO, "rev-parse", a.new)
    cases_path = os.path.join(HERE, "cases.jsonl")
    results_path = os.path.join(HERE, "results.jsonl")
    with open(cases_path, encoding="utf-8") as f:
        cases = [json.loads(line) for line in f]
    if a.summary_only:
        with open(results_path, encoding="utf-8") as f:
            print(summarize([json.loads(line) for line in f], cases))
        return
    t0 = time.monotonic()
    os.makedirs(a.work, exist_ok=True)
    regen = os.path.join(a.work, "cases.regen.jsonl")
    rc, out = sh([sys.executable, "-I", os.path.join(HERE, "gen.py"), "--repo", REPO, "--rev", OLD_SHA,
                  "--out", regen], cwd=REPO)
    if rc or open(regen, "rb").read() != open(cases_path, "rb").read():
        sys.exit("run.py: cases.jsonl is not what gen.py generates from --old\n" + out)
    old_tree = worktree(os.path.join(a.work, "old"), OLD_SHA)
    new_tree = worktree(os.path.join(a.work, "new"), new_sha)
    exe = build_old(old_tree, os.path.join(a.work, "old-target"))
    sg = ast_grep(a.work, a.ast_grep)

    def check_old():
        rc, out = sh([exe, "--exact", OLD_TEST], cwd=old_tree)
        return judge_old(rc, out)

    def check_new():
        rc, out = sh(["make", "lint-ast", f"AST_GREP={sg}"], cwd=new_tree)
        return judge_new(rc, out)

    old_cache, new_cache = {}, {}
    results = []
    for n, c in enumerate(cases, 1):
        o, o_how = run_case(old_tree, c, check_old, old_cache)
        w, w_how = run_case(new_tree, c, check_new, new_cache)
        results.append({"id": c["id"], "file": c["file"], "line": c["line"], "kind": c["kind"],
                        "class": c["class"], "trait": c["trait"], "method": c["method"],
                        "OLD": o, "NEW": w, "old_plant": o_how, "new_plant": w_how})
        print(f"[{n}/{len(cases)}] {c['id']} OLD={o} NEW={w}", file=sys.stderr, flush=True)
    results.sort(key=lambda r: r["id"])
    with open(results_path, "w", encoding="utf-8", newline="\n") as f:
        for r in results:
            f.write(json.dumps(r, sort_keys=True, ensure_ascii=True, separators=(",", ":")) + "\n")
    digest = hashlib.sha256(open(results_path, "rb").read()).hexdigest()
    print(summarize(results, cases))
    print(f"results.jsonl sha256={digest}")
    print(f"wall time {time.monotonic() - t0:.0f}s old={OLD_SHA} new={new_sha}")


if __name__ == "__main__":
    main()
