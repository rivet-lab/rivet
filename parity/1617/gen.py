"""Generate the #1617 parity corpus: mechanical mutations of every real trait site of a revision.

Usage: python3 -I parity/1617/gen.py [--rev origin/main] [--out parity/1617/cases.jsonl]

Stdlib only, deterministic: files in sorted path order, sites in source order, no randomness.
Mutated files need not compile: neither check compiles them (the OLD test parses product files
with syn, NEW runs ast-grep), so the bodies are `todo!()` and extension impls name an unchecked
helper trait `ParityExt` that is never declared.
"""

import argparse
import hashlib
import json
import re
import subprocess
import sys

KIND_ORDER = [
    "a.default",
    "b.async", "b.unsafe", "b.const",
    "c.doc", "c.cfg_attr",
    "d.box", "d.ref", "d.ref_mut", "d.arc", "d.dyn_send", "d.blanket",
    "e.macro_rules", "e.nested_mod",
    "control.unchanged", "control.newtype",
]

ROOT_RE = re.compile(r"^(src/.*|crates/[^/]+/src/.*)\.rs$")
IDENT_START = re.compile(r"[A-Za-z_]")
IDENT_REST = re.compile(r"[A-Za-z0-9_]*")


def git(repo, *args, data=None):
    """Run git in `repo` and return its stdout bytes."""
    return subprocess.run(["git", "-C", repo, *args], input=data, check=True,
                          capture_output=True).stdout


def read_tree(repo, rev):
    """Every `src/**` and `crates/*/src/**` Rust file of `rev`, as (path, text), in path order."""
    names = git(repo, "ls-tree", "-r", "-z", "--name-only", rev).split(b"\0")
    paths = sorted(n.decode() for n in names if n and ROOT_RE.match(n.decode()))
    out = []
    for p in paths:
        out.append((p, git(repo, "show", f"{rev}:{p}").decode("utf-8")))
    return out


def lex(text):
    """Rust tokens as (kind, text, start, end); comments and whitespace dropped."""
    toks = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
            continue
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            i = j
            continue
        m = re.compile(r'(?:b|c)?r(#*)"').match(text, i)
        if m:
            close = '"' + m.group(1)
            j = text.find(close, m.end())
            j = n if j < 0 else j + len(close)
            toks.append(("lit", text[i:j], i, j))
            i = j
            continue
        if c == '"' or (c in "bc" and text.startswith('"', i + 1)):
            j = i + (1 if c == '"' else 2)
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            toks.append(("lit", text[i:j + 1], i, j + 1))
            i = j + 1
            continue
        if c == "'" or (c == "b" and text.startswith("'", i + 1)):
            k = i + (1 if c == "'" else 2)
            if k < n and text[k] == "\\":
                j = k + 1
                while j < n and text[j] != "'":
                    j += 1
                toks.append(("lit", text[i:j + 1], i, j + 1))
                i = j + 1
                continue
            if k + 1 < n and text[k + 1] == "'":
                toks.append(("lit", text[i:k + 2], i, k + 2))
                i = k + 2
                continue
            m = IDENT_REST.match(text, k)
            toks.append(("lifetime", text[i:m.end()], i, m.end()))
            i = m.end()
            continue
        if text.startswith("r#", i) and i + 2 < n and IDENT_START.match(text[i + 2]):
            m = IDENT_REST.match(text, i + 3)
            toks.append(("ident", text[i + 2:m.end()], i, m.end()))
            i = m.end()
            continue
        if IDENT_START.match(c):
            m = IDENT_REST.match(text, i + 1)
            toks.append(("ident", text[i:m.end()], i, m.end()))
            i = m.end()
            continue
        if c.isdigit():
            m = IDENT_REST.match(text, i + 1)
            toks.append(("lit", text[i:m.end()], i, m.end()))
            i = m.end()
            continue
        toks.append(("punct", c, i, i + 1))
        i += 1
    return toks


def match_pairs(toks):
    """Index of the matching close for every `(`, `[`, `{` token."""
    pairs, stack = {}, []
    for k, t in enumerate(toks):
        if t[0] != "punct":
            continue
        if t[1] in "([{":
            stack.append(k)
        elif t[1] in ")]}" and stack:
            pairs[stack.pop()] = k
    return pairs


def item_start(toks, pairs, k):
    """First token of the item whose keyword or body is at `k`: back over attributes and qualifiers to `;`, `{`, `}` or `,`."""
    opens = {v: o for o, v in pairs.items()}
    j = k
    while j > 0:
        p = toks[j - 1]
        if p[0] == "punct" and p[1] in ";{},":
            break
        if p[0] == "punct" and p[1] in ")]" and j - 1 in opens:
            j = opens[j - 1]
            continue
        j -= 1
    return j


def attrs_at(toks, pairs, start, stop):
    """The outer attributes `#[...]` from token `start` before `stop`, as token slices, and the index after them."""
    out, j = [], start
    while j + 1 < stop and toks[j][1] == "#" and toks[j + 1][1] == "[":
        close = pairs.get(j + 1, j + 1)
        out.append(toks[j + 2:close])
        j = close + 1
    return out, j


def cfg_class(ts):
    """The test gate a cfg predicate token slice holds only under: 'cfg-test', 'testkit' or None."""
    def parse(pos):
        name = ts[pos][1] if pos < len(ts) else ""
        pos += 1
        if pos < len(ts) and ts[pos][1] == "=":
            val = ts[pos + 1][1].strip('"') if pos + 1 < len(ts) else ""
            return ("kv", name, val), pos + 2
        if pos < len(ts) and ts[pos][1] == "(":
            kids, pos = [], pos + 1
            while pos < len(ts) and ts[pos][1] != ")":
                kid, pos = parse(pos)
                kids.append(kid)
                if pos < len(ts) and ts[pos][1] == ",":
                    pos += 1
            return ("list", name, kids), pos + 1
        return ("word", name), pos

    def judge(node):
        if node[0] == "word":
            return "cfg-test" if node[1] == "test" else None
        if node[0] == "kv":
            return "testkit" if node[1] == "feature" and node[2] == "testkit" else None
        kids = [judge(k) for k in node[2]]
        if node[1] == "all":
            return next((k for k in kids if k), None)
        if node[1] == "any" and kids and all(kids):
            return "testkit" if "testkit" in kids else "cfg-test"
        return None

    if not ts:
        return None
    return judge(parse(0)[0])


def attr_class(attrs):
    """The test gate a list of attributes puts an item under."""
    for a in attrs:
        if a and a[0][1] == "test" and len(a) == 1:
            return "cfg-test"
        if a and a[0][1] == "cfg" and len(a) > 2 and a[1][1] == "(":
            got = cfg_class(a[2:-1])
            if got:
                return got
    return None


def worse(a, b):
    """The stricter of two site classes."""
    rank = {"product": 0, "testkit": 1, "cfg-test": 2}
    return a if rank[a] >= rank[b] else b


def scope_class(toks, pairs, k):
    """The class the enclosing braced items of token `k` put it in."""
    cls = "product"
    for o, c in pairs.items():
        if toks[o][1] == "{" and o < k < c:
            got = attr_class(attrs_at(toks, pairs, item_start(toks, pairs, o), o)[0])
            if got:
                cls = worse(cls, got)
    return cls


def file_classes(files):
    """Class of every file from the `mod x;` lines that reach it."""
    by_path = dict(files)
    decls = {}
    for path, text in files:
        toks = lex(text)
        pairs = match_pairs(toks)
        stem = path.rsplit("/", 1)
        base = stem[0]
        name = stem[1][:-3]
        child_dir = base if name in ("mod", "lib", "main") else f"{base}/{name}"
        for k in range(len(toks) - 2):
            if toks[k][1] == "mod" and toks[k + 1][0] == "ident" and toks[k + 2][1] == ";":
                attrs, _ = attrs_at(toks, pairs, item_start(toks, pairs, k), k)
                cls = worse(attr_class(attrs) or "product", scope_class(toks, pairs, k))
                for cand in (f"{child_dir}/{toks[k + 1][1]}.rs", f"{child_dir}/{toks[k + 1][1]}/mod.rs"):
                    if cand in by_path:
                        decls.setdefault(cand, []).append((path, cls))
    memo = {}

    def of(p, seen=()):
        if p in memo:
            return memo[p]
        if p not in decls or p in seen:
            return "product"
        got = None
        for parent, cls in decls[p]:
            c = worse(cls, of(parent, seen + (p,)))
            got = c if got is None else min(got, c, key=["product", "testkit", "cfg-test"].index)
        memo[p] = got
        return got

    return {p: of(p) for p, _ in files}


def in_macro_rules(toks, pairs, k):
    """Whether token `k` sits inside a `macro_rules!` body."""
    for o, c in pairs.items():
        if o < k < c and o >= 3 and toks[o - 3][1] == "macro_rules" and toks[o - 2][1] == "!":
            return True
    return False


def trait_sites(path, text):
    """Every trait declaration of a file: name, line, item span, body span and its required methods."""
    toks = lex(text)
    pairs = match_pairs(toks)
    sites = []
    for k, t in enumerate(toks):
        if t[0] != "ident" or t[1] != "trait" or k + 1 >= len(toks) or toks[k + 1][0] != "ident":
            continue
        j = k + 2
        while j < len(toks) and toks[j][1] not in ("{", ";", "="):
            if toks[j][1] in "([" and j in pairs:
                j = pairs[j]
            j += 1
        if j >= len(toks) or toks[j][1] != "{":
            continue
        start = item_start(toks, pairs, k)
        attrs, decl = attrs_at(toks, pairs, start, k)
        sites.append({
            "name": toks[k + 1][1],
            "line": text.count("\n", 0, t[2]) + 1,
            "decl_at": toks[decl][2],
            "body_open": j,
            "body_close": pairs[j],
            "attr_class": attr_class(attrs),
            "scope_class": scope_class(toks, pairs, k),
            "in_macro": in_macro_rules(toks, pairs, k),
            "methods": trait_methods(text, toks, pairs, j, pairs[j]),
            "end": toks[pairs[j]][3],
        })
    return sites


def trait_methods(text, toks, pairs, open_, close):
    """The fn items of a trait body, each with its span, qualifiers and whether it has a body."""
    out = []
    j = open_ + 1
    while j < close:
        first = j
        fn_at = None
        while j < close and toks[j][1] not in (";", "{"):
            if toks[j][1] == "fn" and fn_at is None:
                fn_at = j
            if toks[j][1] in "([" and j in pairs:
                j = pairs[j]
            j += 1
        if j >= close:
            break
        has_body = toks[j][1] == "{"
        end = pairs[j] if has_body else j
        if has_body and end + 1 < close and toks[end + 1][1] == ";":
            end += 1
        quals_ok = False
        if fn_at is not None and toks[fn_at + 1][0] == "ident":
            _, after = attrs_at(toks, pairs, first, fn_at)
            quals_ok = all(x[1] in QUALS or x[0] == "lit" for x in toks[after:fn_at])
        if quals_ok:
            out.append({
                "name": toks[fn_at + 1][1],
                "line": text.count("\n", 0, toks[fn_at][2]) + 1,
                "item_at": toks[first][2],
                "qual_at": toks[after][2],
                "fn_at": toks[fn_at][2],
                "quals": [x[1] for x in toks[after:fn_at] if x[0] == "ident"],
                "semi_at": toks[j][2],
                "required": not has_body,
            })
        j = end + 1
    return out


def indent_of(text, at):
    """The leading whitespace of the line holding offset `at`."""
    ls = text.rfind("\n", 0, at) + 1
    m = re.match(r"[ \t]*", text[ls:])
    return m.group(0)


QUAL_ORDER = ["const", "async", "unsafe"]
QUALS = {"const", "async", "unsafe", "extern", "default", "pub"}


def with_quals(quals, add):
    """The qualifier prefix with `add` inserted in Rust's order, or None when the signature cannot take it."""
    if add in quals or (add == "const" and "async" in quals) or (add == "async" and "const" in quals):
        return None
    if add == "const" and "extern" in quals:
        return None
    have = set(quals) | {add}
    lead = [q for q in QUAL_ORDER if q in have]
    rest = [q for q in quals if q not in QUAL_ORDER]
    return " ".join(lead + rest)


def method_case(text, m, kind):
    """The edit that gives required method `m` a default body under mutation `kind`, or None."""
    a, z = m["item_at"], m["semi_at"] + 1
    sig_tail = text[m["fn_at"]:m["semi_at"]]
    head = text[a:m["qual_at"]]
    qual = text[m["qual_at"]:m["fn_at"]]
    body = " { todo!() }"
    ind = indent_of(text, a)
    if kind == "a.default":
        new = head + qual + sig_tail + body
    elif kind in ("b.async", "b.unsafe", "b.const"):
        q = with_quals(m["quals"], kind[2:])
        if q is None:
            return None
        extern = ""
        if "extern" in m["quals"]:
            ex = re.search(r"extern\s*(\"[^\"]*\")?", qual)
            extern = ""
            q = " ".join(x for x in q.split() if x != "extern")
            extern = (ex.group(0) + " ") if ex else ""
        new = head + q + " " + extern + sig_tail + body
    elif kind == "c.doc":
        new = "/// parity: generated default body\n" + ind + head + qual + sig_tail + body
    elif kind == "c.cfg_attr":
        new = "#[cfg_attr(not(test), inline)]\n" + ind + head + qual + sig_tail + body
    else:
        raise ValueError(kind)
    return {"op": "replace", "at": a, "old": text[a:z], "new": new}


def defaulted_copy(text, site):
    """The trait's declaration text from its visibility on, with every required method given a default body."""
    a, z = site["decl_at"], site["end"]
    out = text[a:z]
    for m in sorted(site["methods"], key=lambda m: -m["semi_at"]):
        if m["required"]:
            s = m["semi_at"] - a
            out = out[:s] + " { todo!() }" + out[s + 1:]
    return out


def appended(text, code):
    """An append edit at the end of the file."""
    sep = "" if text.endswith("\n") else "\n"
    return {"op": "append", "at": len(text), "old": "", "new": sep + "\n" + code + "\n"}


EXT = {
    "d.box": "impl ParityExt for Box<dyn {T}> {{\n    fn parity_ext(&self) {{}}\n}}",
    "d.ref": "impl ParityExt for &dyn {T} {{\n    fn parity_ext(&self) {{}}\n}}",
    "d.ref_mut": "impl ParityExt for &mut dyn {T} {{\n    fn parity_ext(&self) {{}}\n}}",
    "d.arc": "impl ParityExt for Arc<dyn {T}> {{\n    fn parity_ext(&self) {{}}\n}}",
    "d.dyn_send": "impl ParityExt for dyn {T} + Send {{\n    fn parity_ext(&self) {{}}\n}}",
    "d.blanket": "impl<U: {T} + ?Sized> ParityExt for U {{\n    fn parity_ext(&self) {{}}\n}}",
}

NEWTYPE = "struct ParityW(Box<dyn {T}>);\nimpl ParityExt for ParityW {{\n    fn parity_ext(&self) {{}}\n}}"


def make_case(path, text, kind, line, cls, trait, method, edit):
    """One corpus case."""
    return {
        "id": f"{kind}:{path}:{line:05d}:{trait}{'.' + method if method else ''}",
        "kind": kind,
        "file": path,
        "line": line,
        "class": cls,
        "trait": trait,
        "method": method,
        "file_sha256": hashlib.sha256(text.encode()).hexdigest(),
        "ctx": text[max(0, edit["at"] - 400):edit["at"]] if edit else "",
        "edit": edit,
    }


def generate(files):
    """Every case of the corpus, sorted by id."""
    classes = file_classes(files)
    cases = []
    for path, text in files:
        cases.append(make_case(path, text, "control.unchanged", 1, classes[path], "", "", None))
        for site in trait_sites(path, text):
            cls = worse(classes[path], site["scope_class"])
            if site["attr_class"]:
                cls = worse(cls, site["attr_class"])
            T = site["name"]
            for m in site["methods"]:
                if not m["required"]:
                    continue
                for kind in ("a.default", "b.async", "b.unsafe", "b.const", "c.doc", "c.cfg_attr"):
                    e = method_case(text, m, kind)
                    if e:
                        cases.append(make_case(path, text, kind, m["line"], cls, T, m["name"], e))
            if cls == "product":
                for kind, tpl in EXT.items():
                    cases.append(make_case(path, text, kind, site["line"], cls, T, "",
                                           appended(text, tpl.format(T=T))))
                cases.append(make_case(path, text, "control.newtype", site["line"], cls, T, "",
                                       appended(text, NEWTYPE.format(T=T))))
            copy = defaulted_copy(text, site)
            if site["methods"]:
                cases.append(make_case(path, text, "e.macro_rules", site["line"], cls, T, "", appended(
                    text, "macro_rules! parity_redeclare {\n    () => {\n" + copy + "\n    };\n}")))
                cases.append(make_case(path, text, "e.nested_mod", site["line"], cls, T, "", appended(
                    text, "mod parity_nested {\n" + copy + "\n}")))
    ids = [c["id"] for c in cases]
    if len(set(ids)) != len(ids):
        sys.exit("gen.py: duplicate case ids")
    return sorted(cases, key=lambda c: c["id"])


def main():
    """Write cases.jsonl for `--rev`."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=".")
    ap.add_argument("--rev", default="origin/main")
    ap.add_argument("--out", default="parity/1617/cases.jsonl")
    a = ap.parse_args()
    files = read_tree(a.repo, a.rev)
    cases = generate(files)
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        for c in cases:
            f.write(json.dumps(c, sort_keys=True, ensure_ascii=True, separators=(",", ":")) + "\n")
    counts = {}
    for c in cases:
        counts[c["kind"]] = counts.get(c["kind"], 0) + 1
    print(json.dumps({k: counts.get(k, 0) for k in KIND_ORDER}))


if __name__ == "__main__":
    main()
