#!/usr/bin/env python3
"""Generated parity corpus for PR #1621: plant an environment access at every non-test fn body of REV, in every spelling.

Usage: python3 parity/1621/gen.py [--repo .] [--rev origin/main] [--out parity/1621/cases.jsonl]

Deterministic: files in sorted order, sites in source order, spellings in SPELLINGS order, no randomness.
Each case is one inserted line at a real fn body of REV; run.py applies it to REV (OLD) and to the PR head (NEW).
"""

import argparse
import hashlib
import json
import posixpath
import re
import subprocess
import sys

SCOPE = re.compile(r"^(src/|crates/[^/]+/src/).*\.rs$")

FNS = ("var", "var_os", "vars")


def _args(f, name):
    """The argument text of one call of std::env::<f> with the planted name."""
    if f == "vars":
        return "()", f'.find(|(k, _)| k == "{name}")'
    return f'("{name}")', ""


def _forms(f, name):
    """(spelling, line) for every form of std::env::<f>."""
    a, tail = _args(f, name)
    fp = f"std::env::{f}" if f == "vars" else f"std::env::{f}::<&str>"
    return [
        (f"{f}/path", f"let _ = std::env::{f}{a}{tail};"),
        (f"{f}/use-module", f"{{ use std::env; let _ = env::{f}{a}{tail}; }}"),
        (f"{f}/use-alias", f"{{ use std::env::{f} as rivet_gen_alias; let _ = rivet_gen_alias{a}{tail}; }}"),
        (f"{f}/glob-import", f"{{ use std::env::*; let _ = {f}{a}{tail}; }}"),
        (f"{f}/ufcs-fn-value", f"{{ let rivet_gen_f = {fp}; let _ = rivet_gen_f{a}{tail}; }}"),
        (f"{f}/macro-rules", f"{{ macro_rules! rivet_gen_m {{ () => {{ std::env::{f}{a}{tail} }}; }} let _ = rivet_gen_m!(); }}"),
        (f"{f}/closure", f"let _ = (|| std::env::{f}{a}{tail})();"),
        (f"{f}/cfg-test", f"#[cfg(test)] let _ = std::env::{f}{a}{tail};"),
    ]


def spellings(name, in_env_crate):
    """(spelling, line, kind) for one site; kind is plant or control."""
    out = [(s, line, "plant") for f in FNS for s, line in _forms(f, name)]
    out.append(("macro/option_env", f'let _ = option_env!("{name}");', "plant"))
    out.append(("macro/env", 'let _ = env!("CARGO_PKG_NAME");', "plant"))
    home = "crate::EnvVar" if in_env_crate else "::rivet_env::EnvVar"
    out.append(("control/env-var", f"let _ = {home}::StateUrl.var();", "control"))
    return out


NOT_COMPILING = [
    ("set_var", "std::env::set_var is unsafe in edition 2024 and every crate denies unsafe_code"),
    ("remove_var", "std::env::remove_var is unsafe in edition 2024 and every crate denies unsafe_code"),
    ("env!(\"RIVET_*\")", "env! of an unset name is a compile error; the env! spelling plants CARGO_PKG_NAME"),
]

TOKEN = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<lc>//[^\n]*)
  | (?P<bc>/\*)
  | (?P<raw>(?:br|cr|r)\#*")
  | (?P<str>(?:b|c)?")
  | (?P<chr>b?'(?:[^'\\\n]|\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]{1,6}\}|.))')
  | (?P<life>'[A-Za-z_][A-Za-z0-9_]*)
  | (?P<ident>r\#[A-Za-z_][A-Za-z0-9_]*|[A-Za-z_][A-Za-z0-9_]*)
  | (?P<num>[0-9][A-Za-z0-9_.]*)
  | (?P<punct>::|=>|->|.)
    """,
    re.X | re.S,
)


def tokens(text):
    """(kind, value, start, end) for every token outside whitespace and comments."""
    out, i, n = [], 0, len(text)
    while i < n:
        m = TOKEN.match(text, i)
        k = m.lastgroup
        if k == "bc":
            depth, j = 1, m.end()
            while depth and j < n:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            i = j
            continue
        if k == "raw":
            hashes = m.group().count("#")
            end = text.find('"' + "#" * hashes, m.end())
            j = end + 1 + hashes
            out.append(("str", text[m.start():j], m.start(), j))
            i = j
            continue
        if k == "str":
            j = m.end()
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(("str", text[m.start():j + 1], m.start(), j + 1))
            i = j + 1
            continue
        if k not in ("ws", "lc"):
            out.append((k, m.group(), m.start(), m.end()))
        i = m.end()
    return out


def attr_texts(toks, i):
    """Outer attributes immediately before token i, as squashed text."""
    out, j = [], i - 1
    while j >= 0 and toks[j][1] == "]":
        depth, k = 0, j
        while k >= 0:
            if toks[k][1] == "]":
                depth += 1
            elif toks[k][1] == "[":
                depth -= 1
                if depth == 0:
                    break
            k -= 1
        if k >= 1 and toks[k - 1][1] == "#":
            out.append("".join(t[1] for t in toks[k + 1:j]))
            j = k - 2
        else:
            break
    return out


def is_test_attr(attrs):
    """True when an attribute list gates the item to test builds or marks a test fn."""
    for a in attrs:
        if a in ("test", "cfg(test)") or a.endswith("::test") or a.startswith("cfg(all(test,"):
            return True
    return False


def scan_file(text):
    """Return (fn sites, mod decls) of one file.

    A site is a dict: name, sig, body (offset after the inner attributes of the body brace), test, why_skipped.
    A mod decl is (name, path_attr or None, test, inline_parents).
    """
    toks = tokens(text)
    n = len(toks)
    sites, mods = [], []
    # stack entries: (closer, ctx) with ctx one of item, test, macro, fnbody-test, fnbody
    stack = []

    def ctx_test():
        return any(c in ("test",) for _, c, _ in stack)

    def ctx_macro():
        return any(c == "macro" for _, c, _ in stack)

    def inline_mods():
        return [m for _, c, m in stack if m is not None]

    pending = None
    test_pending = None
    file_test = False
    i = 0
    while i < n:
        k, v, s, e = toks[i]
        if v == "#" and i + 2 < n and (toks[i + 1][1] == "[" or (toks[i + 1][1] == "!" and toks[i + 2][1] == "[")):
            inner = toks[i + 1][1] == "!"
            a = i + 2 if inner else i + 1
            depth, c = 0, a
            while c < n:
                if toks[c][1] == "[":
                    depth += 1
                elif toks[c][1] == "]":
                    depth -= 1
                    if depth == 0:
                        break
                c += 1
            if is_test_attr(["".join(t[1] for t in toks[a + 1:c])]):
                if inner and not stack:
                    file_test = True
                elif not inner:
                    test_pending = len(stack)
            i += 1
            continue
        if v == ";" and test_pending == len(stack):
            test_pending = None
        if v in ("{", "(", "["):
            ctx = "item"
            mod_name = None
            if pending is not None and v == "{":
                ctx, mod_name = pending
                pending = None
            elif v == "{" and test_pending == len(stack):
                ctx = "test"
                test_pending = None
            elif i >= 2 and toks[i - 1][1] == "!" and toks[i - 2][0] == "ident":
                ctx = "macro"
            elif i >= 3 and toks[i - 2][1] == "!" and toks[i - 3][1] == "macro_rules":
                ctx = "macro"
            stack.append(({"{": "}", "(": ")", "[": "]"}[v], ctx, mod_name))
            i += 1
            continue
        if v in ("}", ")", "]"):
            if stack:
                stack.pop()
            i += 1
            continue
        if k == "ident" and v == "mod" and i + 1 < n and toks[i + 1][0] == "ident":
            attrs = attr_texts(toks, _item_start(toks, i))
            name = toks[i + 1][1]
            test = is_test_attr(attrs) or ctx_test()
            path = None
            for a in attrs:
                pm = re.match(r'^path="(.*)"$', a)
                if pm:
                    path = pm.group(1)
            if i + 2 < n and toks[i + 2][1] == ";" and not ctx_macro():
                mods.append((name, path, test, inline_mods()))
            elif i + 2 < n and toks[i + 2][1] == "{":
                pending = ("test" if test else "item", name)
            test_pending = None
            i += 2
            continue
        if k == "ident" and v == "fn" and i + 1 < n and toks[i + 1][0] == "ident":
            start = _item_start(toks, i)
            attrs = attr_texts(toks, start)
            quals = [t[1] for t in toks[start:i]]
            j, depth = i + 2, 0
            while j < n:
                tv = toks[j][1]
                if tv in ("(", "["):
                    depth += 1
                elif tv in (")", "]"):
                    depth -= 1
                elif depth == 0 and tv in ("{", ";"):
                    break
                j += 1
            if j >= n or toks[j][1] == ";":
                i += 2
                continue
            sig = " ".join(t[1] for t in toks[start:j])
            test = is_test_attr(attrs) or ctx_test()
            why = None
            if ctx_macro():
                why = "inside a macro invocation or macro_rules body"
            elif "const" in quals:
                why = "const fn: a runtime env read does not compile there"
            body = toks[j][3]
            b = j + 1
            while b + 1 < n and toks[b][1] == "#" and toks[b + 1][1] == "!":
                depth, c = 0, b + 2
                while c < n:
                    if toks[c][1] == "[":
                        depth += 1
                    elif toks[c][1] == "]":
                        depth -= 1
                        if depth == 0:
                            break
                    c += 1
                body = toks[c][3]
                b = c + 1
            sites.append({"name": toks[i + 1][1], "sig": sig, "body": body, "test": test, "why_skipped": why})
            stack.append(("}", "test" if test else "fnbody", None))
            test_pending = None
            i = j + 1
            continue
        i += 1
    if file_test:
        for x in sites:
            x["test"] = True
        mods = [(m, p, True, il) for m, p, _, il in mods]
    return sites, mods


QUALS = {"pub", "crate", "self", "super", "in", "const", "async", "unsafe", "extern", "default", "(", ")", "str"}


def _item_start(toks, i):
    """Index of the first qualifier token of the item whose keyword is at i (pub(crate) const async unsafe extern "C")."""
    j = i
    while j > 0:
        pk, pv = toks[j - 1][0], toks[j - 1][1]
        if pv in QUALS or (pk == "str" and j >= 2 and toks[j - 2][1] == "extern"):
            j -= 1
        else:
            break
    return j


def git(repo, *a):
    """Run git in repo and return stdout bytes."""
    return subprocess.run(["git", "-C", repo, *a], check=True, capture_output=True).stdout


def read_tree(repo, rev):
    """{path: text} for every in-scope .rs file at rev, and every path the old guard scanned."""
    names = git(repo, "ls-tree", "-r", "-z", "--name-only", rev).decode().split("\0")
    scope = sorted(p for p in names if SCOPE.match(p))
    guard = sorted(p for p in names if p.endswith(".rs") and (p.startswith("src/") or p.startswith("crates/")))
    text = {p: git(repo, "show", f"{rev}:{p}").decode() for p in scope}
    return text, guard


def roots(files):
    """Crate roots in scope: lib.rs, main.rs and bin/*.rs of each src/."""
    out = []
    for p in files:
        d, b = posixpath.split(p)
        if (d.endswith("src") and b in ("lib.rs", "main.rs")) or d.endswith("src/bin"):
            out.append(p)
    return sorted(out)


def module_tree(files, scans):
    """{path: test} for every file a crate root reaches through mod declarations."""
    reach = {}
    todo = [(r, False) for r in roots(files)]
    while todo:
        p, test = todo.pop()
        if p in reach and (not reach[p] or test):
            continue
        reach[p] = test
        d, b = posixpath.split(p)
        is_root = b in ("lib.rs", "main.rs", "mod.rs") or d.endswith("src/bin")
        base = d if is_root else posixpath.join(d, b[:-3])
        for name, path, mtest, inline in scans[p][1]:
            sub = posixpath.join(base, *inline)
            if path is not None:
                cand = [posixpath.normpath(posixpath.join(sub if inline else d, path))]
            else:
                cand = [posixpath.join(sub, name + ".rs"), posixpath.join(sub, name, "mod.rs")]
            for c in cand:
                if c in files:
                    todo.append((c, test or mtest))
                    break
    return reach


def plant_name(cid):
    """The RIVET_* literal of a case: fixed by its id."""
    return "RIVET_GEN_" + hashlib.sha256(cid.encode()).hexdigest()[:10].upper()


def main():
    """Write cases.jsonl and print the site census."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=".")
    ap.add_argument("--rev", default="origin/main")
    ap.add_argument("--out", default="parity/1621/cases.jsonl")
    a = ap.parse_args()
    rev = git(a.repo, "rev-parse", a.rev).decode().strip()
    text, guard = read_tree(a.repo, rev)
    files = set(text)
    scans = {p: scan_file(text[p]) for p in sorted(text)}
    reach = module_tree(files, scans)
    census = {"rev": rev, "files": len(text), "unreached_files": sorted(files - set(reach)),
              "test_files": sorted(p for p, t in reach.items() if t),
              "files_old_guard_did_not_scan": sorted(files - set(guard)),
              "fns": 0, "test_fns": 0, "skipped": {}, "sites": 0, "cases": 0,
              "not_compiling_spellings": NOT_COMPILING}
    cases = []
    site_no = 0
    for p in sorted(text):
        t = text[p]
        file_test = reach.get(p, False)
        for s in scans[p][0]:
            census["fns"] += 1
            if s["test"] or file_test:
                census["test_fns"] += 1
                continue
            if s["why_skipped"]:
                census["skipped"][s["why_skipped"]] = census["skipped"].get(s["why_skipped"], 0) + 1
                continue
            line = t.count("\n", 0, s["body"]) + 2
            site_no += 1
            in_env = p.startswith("crates/rivet-env/")
            for k, (sp, _, kind) in enumerate(spellings("", in_env)):
                cid = f"s{site_no:05d}-{sp}"
                name = plant_name(cid)
                code = spellings(name, in_env)[k][1]
                cases.append({"id": cid, "file": p, "line": line, "offset": s["body"], "fn": s["name"],
                              "spelling": sp, "kind": kind, "code": code})
    census["sites"] = site_no
    census["cases"] = len(cases)
    cases.sort(key=lambda c: c["id"])
    with open(a.out, "w", encoding="utf-8", newline="\n") as fh:
        for c in cases:
            fh.write(json.dumps(c, sort_keys=True, ensure_ascii=False) + "\n")
    json.dump(census, sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
