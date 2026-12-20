"""Generate the parity corpus of PR #1618 by planting banned uses into the real functions of the OLD tree."""
import argparse
import json
import re
import subprocess
import sys

ROOTS = {
    "src/main.rs": "src/main.rs",
    "src/bin/rivet-mcp.rs": "src/bin/rivet-mcp.rs",
}
CRATE_DIRS = ["crates/rivet-config", "crates/rivet-core", "crates/rivet-source", "crates/rivet-state"]

GUARDS = {
    "G1": "error_code_ratchet::uncoded_bails_only_shrink",
    "G2": "secret_expose_ratchet::a_zeroized_text_credential_is_a_secret_everywhere_outside_its_module",
    "G3": "harness_env_hygiene_guard::no_live_or_common_test_sets_process_env",
    "G4": "harness_env_hygiene_guard::no_lib_test_sets_the_state_url_for_the_process",
    "G5": "pr_ready.py ADDED_LINE_RULES catch_unwind row",
}

ITEMS = {
    "anyhow::bail": {"guard": "G1", "lint": "clippy::disallowed_macros", "dep": "anyhow", "reexport": "anyhow::bail", "name": "bail"},
    "anyhow::ensure": {"guard": "G1", "lint": "clippy::disallowed_macros", "dep": "anyhow", "reexport": "anyhow::ensure", "name": "ensure"},
    "anyhow::anyhow": {"guard": "G1", "lint": "clippy::disallowed_macros", "dep": "anyhow", "reexport": "anyhow::anyhow", "name": "anyhow"},
    "zeroize::Zeroizing<String>": {"guard": "G2", "lint": "clippy::disallowed_types", "dep": "zeroize", "reexport": "zeroize::Zeroizing", "name": "Zeroizing"},
    "std::panic::catch_unwind": {"guard": "G5", "lint": "clippy::disallowed_methods", "dep": None, "reexport": "std::panic::catch_unwind", "name": "catch_unwind"},
    "futures_util::FutureExt::catch_unwind": {"guard": "G5", "lint": "clippy::disallowed_methods", "dep": "futures-util", "reexport": "futures_util::FutureExt", "name": "FutureExt"},
    "std::env::set_var(RIVET_STATE_URL)": {"guard": "G4", "lint": "clippy::disallowed_methods", "dep": None, "reexport": "std::env::set_var", "name": "set_var"},
}

UNSAFE = ["#[expect(unsafe_code)]", "// SAFETY: parity plant, never run"]


def nested(p, ret, body):
    """A nested fn named p returning ret whose body lines are body."""
    return [f"fn {p}() -> {ret} {{"] + ["    " + b for b in body] + ["}"]


def mac(p, body):
    """A local macro_rules wrapping body lines, then its call."""
    return [f"macro_rules! {p}_m {{", "    () => {{"] + ["        " + b for b in body] + ["    }};", "}"]


def macro_item(kind, p, fac):
    """Templates for the anyhow macros: (spelling -> (lines, primary line index))."""
    R = "anyhow::Result<()>"
    args = {"bail": '"parity"', "ensure": 'false, "parity"', "anyhow": '"parity"'}[kind]
    if kind == "anyhow":
        def wrap(call, pre=()):
            """The expression call bound to _, after pre lines."""
            return list(pre) + [f"let _ = {call};"]
        out = {
            "full_path": (wrap(f"anyhow::anyhow!({args})"), 0),
            "abs_path": (wrap(f"::anyhow::anyhow!({args})"), 0),
            "use_import": (wrap(f"anyhow!({args})", ["use anyhow::anyhow;"]), 1),
            "use_alias": (wrap(f"{p}_a!({args})", [f"use anyhow::anyhow as {p}_a;"]), 1),
            "glob_import": (wrap(f"anyhow!({args})", ["use anyhow::*;"]), 1),
            "facade_reexport": (wrap(f"crate::{fac}::anyhow!({args})"), 0),
            "closure": ([f"let _ = || anyhow::anyhow!({args});"], 0),
            "cfg_test": (["#[cfg(test)]"] + nested(p, "anyhow::Error", [f"anyhow::anyhow!({args})"]), 2),
            "spaced": (wrap(f"anyhow::anyhow! ({args})"), 0),
            "brace_delim": (wrap(f"anyhow::anyhow! {{ {args} }}"), 0),
        }
        m = mac(p, [f"let _ = anyhow::anyhow!({args});"]) + [f"{p}_m!();"]
        out["macro_rules"] = (m, 2)
        return out
    tail = [] if kind == "bail" else ["Ok(())"]
    semi = "" if kind == "bail" else ";"

    def fn(call, pre=()):
        """call inside a nested fn returning an anyhow Result."""
        return nested(p, R, list(pre) + [call + semi] + tail)
    out = {
        "full_path": (fn(f"anyhow::{kind}!({args})"), 1),
        "abs_path": (fn(f"::anyhow::{kind}!({args})"), 1),
        "use_import": (fn(f"{kind}!({args})", [f"use anyhow::{kind};"]), 2),
        "use_alias": (fn(f"{p}_a!({args})", [f"use anyhow::{kind} as {p}_a;"]), 2),
        "glob_import": (fn(f"{kind}!({args})", ["use anyhow::*;"]), 2),
        "facade_reexport": (fn(f"crate::{fac}::{kind}!({args})"), 1),
        "closure": ([f"let _ = || -> {R} {{ anyhow::{kind}!({args}){semi} {''.join(tail)} }};"], 0),
        "cfg_test": (["#[cfg(test)]"] + fn(f"anyhow::{kind}!({args})"), 2),
        "spaced": (fn(f"anyhow::{kind}! ({args})"), 1),
        "brace_delim": (nested(p, R, [f"anyhow::{kind}! {{ {args} }}"] + tail), 1),
    }
    m = mac(p, [f"anyhow::{kind}!({args}){semi}"])
    out["macro_rules"] = (nested(p, R, m + [f"{p}_m!(){semi}"] + tail), 3)
    return out


def zeroizing(p, fac):
    """Templates for zeroize::Zeroizing<String>."""
    T = "zeroize::Zeroizing<String>"
    return {
        "full_path": ([f"let _: Option<{T}> = None;"], 0),
        "abs_path": ([f"let _: Option<::{T}> = None;"], 0),
        "use_import": (["use zeroize::Zeroizing;", "let _: Option<Zeroizing<String>> = None;"], 1),
        "use_alias": ([f"use zeroize::Zeroizing as {p}_t;", f"let _: Option<{p}_t<String>> = None;"], 1),
        "glob_import": (["use zeroize::*;", "let _: Option<Zeroizing<String>> = None;"], 1),
        "facade_reexport": ([f"let _: Option<crate::{fac}::Zeroizing<String>> = None;"], 0),
        "ufcs": (["let _ = zeroize::Zeroizing::new(String::new());"], 0),
        "method_call": (["let _: zeroize::Zeroizing<_> = String::new().into();"], 0),
        "macro_rules": (mac(p, [f"let _: Option<{T}> = None;"]) + [f"{p}_m!();"], 2),
        "closure": ([f"let _ = || -> Option<{T}> {{ None }};"], 0),
        "cfg_test": (["#[cfg(test)]"] + nested(p, f"Option<{T}>", ["None"]), 1),
        "spaced": (["let _: Option<zeroize::Zeroizing <String>> = None;"], 0),
        "string_path": (["let _: Option<zeroize::Zeroizing<std::string::String>> = None;"], 0),
        "type_alias": ([f"type {p}_t = {T};", f"let _: Option<{p}_t> = None;"], 0),
    }


def std_catch(p, fac):
    """Templates for std::panic::catch_unwind."""
    c = "(|| ())"
    return {
        "full_path": ([f"let _ = std::panic::catch_unwind{c};"], 0),
        "abs_path": ([f"let _ = ::std::panic::catch_unwind{c};"], 0),
        "use_import": (["use std::panic::catch_unwind;", f"let _ = catch_unwind{c};"], 1),
        "use_alias": ([f"use std::panic::catch_unwind as {p}_f;", f"let _ = {p}_f{c};"], 1),
        "glob_import": (["use std::panic::*;", f"let _ = catch_unwind{c};"], 1),
        "facade_reexport": ([f"let _ = crate::{fac}::catch_unwind{c};"], 0),
        "fn_pointer": ([f"let {p}_f = std::panic::catch_unwind::<fn(), ()>;", f"fn {p}_n() {{}}", f"let _ = {p}_f({p}_n);"], 0),
        "macro_rules": (mac(p, [f"let _ = std::panic::catch_unwind{c};"]) + [f"{p}_m!();"], 2),
        "closure": ([f"let _ = || std::panic::catch_unwind{c};"], 0),
        "cfg_test": (["#[cfg(test)]"] + nested(p, "std::thread::Result<()>", [f"std::panic::catch_unwind{c}"]), 2),
        "spaced": ([f"let _ = std::panic::catch_unwind ({c[1:-1]});"], 0),
    }


def fut_catch(p, fac):
    """Templates for futures_util::FutureExt::catch_unwind."""
    m = "let _ = async {}.catch_unwind();"
    return {
        "full_path": (["let _ = futures_util::future::FutureExt::catch_unwind(async {});"], 0),
        "abs_path": (["let _ = ::futures_util::FutureExt::catch_unwind(async {});"], 0),
        "method_call": (["use futures_util::FutureExt;", m], 1),
        "use_alias": ([f"use futures_util::FutureExt as {p}_t;", m], 1),
        "anon_import": (["use futures_util::FutureExt as _;", m], 1),
        "glob_import": (["use futures_util::*;", m], 1),
        "facade_reexport": ([f"use crate::{fac}::FutureExt as _;", m], 1),
        "ufcs": (["let _ = futures_util::FutureExt::catch_unwind(async {});"], 0),
        "ufcs_qualified": (["let _ = <_ as futures_util::FutureExt>::catch_unwind(async {});"], 0),
        "macro_rules": (mac(p, ["use futures_util::FutureExt as _;", m]) + [f"{p}_m!();"], 3),
        "closure": (["let _ = || futures_util::FutureExt::catch_unwind(async {});"], 0),
        "cfg_test": (["#[cfg(test)]", f"fn {p}() {{", "    use futures_util::FutureExt as _;", "    " + m, "}"], 3),
    }


def set_var(p, fac):
    """Templates for std::env::set_var of RIVET_STATE_URL."""
    a = '"RIVET_STATE_URL", "parity"'

    def u(call, pre=()):
        """call inside an expected, documented unsafe block after pre lines."""
        return list(pre) + UNSAFE + [f"let () = unsafe {{ {call} }};"]
    out = {
        "full_path": (u(f"std::env::set_var({a})"), 2),
        "abs_path": (u(f"::std::env::set_var({a})"), 2),
        "use_import": (u(f"set_var({a})", ["use std::env::set_var;"]), 3),
        "use_alias": (u(f"{p}_f({a})", [f"use std::env::set_var as {p}_f;"]), 3),
        "glob_import": (u(f"set_var({a})", ["use std::env::*;"]), 3),
        "facade_reexport": (u(f"crate::{fac}::set_var({a})"), 2),
        "fn_pointer": (u(f"{p}_f({a})", [f"let {p}_f = std::env::set_var::<&str, &str>;"]), 0),
        "closure": ([f"let _ = || {{"] + ["    " + x for x in u(f"std::env::set_var({a})")] + ["};"], 3),
        "cfg_test": (["#[cfg(test)]", f"fn {p}() {{"] + ["    " + x for x in u(f"std::env::set_var({a})")] + ["}"], 4),
        "spaced": (u(f"std::env::set_var ({a})"), 2),
        "const_key": (u(f'std::env::set_var({p.upper()}_K, "parity")', [f'const {p.upper()}_K: &str = "RIVET_STATE_URL";']), 3),
    }
    out["macro_rules"] = (mac(p, u(f"std::env::set_var({a})")) + [f"{p}_m!();"], 4)
    return out


LOOKALIKES = {
    "anyhow::bail": lambda p: (["macro_rules! bail {", "    ($e:expr) => { let _ = $e; };", "}", 'bail!("parity");'], 3),
    "anyhow::ensure": lambda p: (["macro_rules! ensure {", "    ($c:expr, $e:expr) => { let _ = ($c, $e); };", "}", 'ensure!(true, "parity");'], 3),
    "anyhow::anyhow": lambda p: (["macro_rules! anyhow {", "    ($e:expr) => { $e };", "}", 'let _ = anyhow!("parity");'], 3),
    "zeroize::Zeroizing<String>": lambda p: (["struct Zeroizing<T>(T);", "let _: Option<Zeroizing<String>> = None;"], 1),
    "std::panic::catch_unwind": lambda p: (["fn catch_unwind<F: FnOnce()>(f: F) { f() }", "catch_unwind(|| ());"], 1),
    "futures_util::FutureExt::catch_unwind": lambda p: ([f"struct {p}_s;", f"impl {p}_s {{ fn catch_unwind(&self) {{}} }}", f"{p}_s.catch_unwind();"], 2),
    "std::env::set_var(RIVET_STATE_URL)": lambda p: (["fn set_var(_: &str, _: &str) {}", 'set_var("RIVET_STATE_URL", "parity");'], 1),
}


def templates(item, p, fac):
    """Every compiling spelling of item for plant prefix p and facade module fac."""
    k = ITEMS[item]["name"]
    if k in ("bail", "ensure", "anyhow"):
        return macro_item(k, p, fac)
    return {"Zeroizing": zeroizing, "catch_unwind": std_catch, "FutureExt": fut_catch, "set_var": set_var}[k](p, fac)


TOKEN = re.compile(
    r"""(?P<ws>\s+)|(?P<lc>//[^\n]*)|(?P<bc>/\*)|(?P<raw>(?:br|cr|r)(?P<h>\#*)")|(?P<str>(?:b|c)?")"""
    r"""|(?P<chr>b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]*\}|.)|[^\\'\n])')|(?P<life>'[A-Za-z_][A-Za-z0-9_]*)"""
    r"""|(?P<id>r\#[A-Za-z_][A-Za-z0-9_]*|[A-Za-z_][A-Za-z0-9_]*)|(?P<num>[0-9][0-9A-Za-z_.]*)|(?P<p>.)""",
    re.S,
)


def lex(text):
    """Tokens (kind, text, start) of Rust source, comments and whitespace dropped."""
    out, i, n = [], 0, len(text)
    while i < n:
        m = TOKEN.match(text, i)
        g = m.lastgroup
        if g == "bc":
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
        if g == "raw":
            close = '"' + m.group("h")
            j = text.find(close, m.end())
            j = n if j < 0 else j + len(close)
            out.append(("lit", text[i:j], i))
            i = j
            continue
        if g == "str":
            j = m.end()
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(("lit", text[i:j + 1], i))
            i = j + 1
            continue
        if g == "h":
            g = "p"
        if g not in ("ws", "lc"):
            kind = {"chr": "lit", "life": "life", "id": "id", "num": "lit", "p": "p"}[g]
            out.append((kind, m.group(0), i))
        i = m.end()
    return out


TEST_ATTR = re.compile(r"^(?:test|[A-Za-z_:]*::test|rstest|cfg\(.*\btest\b.*\)|cfg_attr\(.*\btest\b.*\))$")


def is_test_attr(a):
    """True when the attribute text gates its item to test builds."""
    if "not(test" in a:
        return False
    return bool(TEST_ATTR.match(a))


def parse(text):
    """Functions with bodies and test-gated mod declarations of a Rust file."""
    toks = lex(text)
    fns, test_mods, mods = [], [], []
    stack = [{"test": False, "macro": False}]
    pending, file_test = [], False
    fn_pending = None
    depth = 0
    i = 0
    while i < len(toks):
        k, t, at = toks[i]
        if t == "#" and i + 1 < len(toks) and toks[i + 1][1] in ("[", "!"):
            inner = toks[i + 1][1] == "!"
            j = i + (2 if inner else 1)
            if j < len(toks) and toks[j][1] == "[":
                d, e = 0, j
                while e < len(toks):
                    if toks[e][1] == "[":
                        d += 1
                    elif toks[e][1] == "]":
                        d -= 1
                        if d == 0:
                            break
                    e += 1
                a = "".join(x[1] for x in toks[j + 1:e])
                if inner:
                    if is_test_attr(a):
                        stack[-1]["test"] = True
                        if len(stack) == 1:
                            file_test = True
                else:
                    pending.append(a)
                i = e + 1
                continue
        if k == "id" and t == "fn" and i + 1 < len(toks) and toks[i + 1][0] == "id":
            prev = [x[1] for x in toks[max(0, i - 4):i]]
            fn_pending = {
                "name": toks[i + 1][1], "attrs": list(pending), "depth": depth,
                "const": "const" in prev, "start": toks[i][2],
                "test": stack[-1]["test"] or any(is_test_attr(a) for a in pending),
                "macro": stack[-1]["macro"],
            }
        if k == "id" and t == "mod" and i + 2 < len(toks) and toks[i + 1][0] == "id" and toks[i + 2][1] == ";":
            path = None
            for a in pending:
                pm = re.match(r'^path="(.*)"$', a)
                if pm:
                    path = pm.group(1)
            gated = any(a.startswith("cfg") for a in pending)
            entry = (toks[i + 1][1], path, gated)
            if stack[-1]["test"] or any(is_test_attr(a) for a in pending):
                test_mods.append(entry)
            else:
                mods.append(entry)
        if t in ("(", "[", "{"):
            is_mac = i >= 2 and toks[i - 1][1] == "!" and toks[i - 2][0] == "id"
            is_mac = is_mac or (i >= 3 and toks[i - 2][1] == "!" and toks[i - 3][1] == "macro_rules")
            if t == "{" and fn_pending is not None and depth == fn_pending["depth"]:
                f = fn_pending
                fn_pending = None
                if not f["const"]:
                    f["body"] = at + 1
                    fns.append(f)
                scope_test = f["test"]
                stack.append({"test": scope_test, "macro": stack[-1]["macro"]})
                pending = []
            elif t == "{":
                stack.append({"test": stack[-1]["test"] or any(is_test_attr(a) for a in pending), "macro": stack[-1]["macro"] or is_mac})
                pending = []
            else:
                stack.append({"test": stack[-1]["test"], "macro": stack[-1]["macro"] or is_mac, "paren": True})
            depth += 1
        elif t in (")", "]", "}"):
            if len(stack) > 1:
                stack.pop()
            depth -= 1
            if t == "}":
                pending = []
        elif t == ";":
            if fn_pending is not None and depth == fn_pending["depth"]:
                fn_pending = None
            if not stack[-1].get("paren"):
                pending = []
        i += 1
    return {"fns": fns, "test_mods": test_mods, "mods": mods, "file_test": file_test}


def git(repo, *args):
    """Stdout of a git command in repo."""
    return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True).stdout


def read_tree(repo, sha):
    """{path: text} of every tracked .rs and Cargo.toml file at sha."""
    names = [n for n in git(repo, "ls-tree", "-r", "-z", "--name-only", sha).decode().split("\0") if n]
    want = sorted(n for n in names if n.endswith(".rs") or n.endswith("Cargo.toml"))
    inp = "".join(f"{sha}:{n}\n" for n in want).encode()
    raw = subprocess.run(["git", "-C", repo, "cat-file", "--batch"], input=inp, check=True, capture_output=True).stdout
    out, pos = {}, 0
    for n in want:
        nl = raw.index(b"\n", pos)
        size = int(raw[pos:nl].split()[2])
        out[n] = raw[nl + 1:nl + 1 + size].decode("utf-8")
        pos = nl + 1 + size + 1
    return out


def deps(tree, manifest):
    """Normal dependency names of a Cargo.toml."""
    names, on = set(), False
    for line in tree.get(manifest, "").splitlines():
        s = line.strip()
        if s.startswith("["):
            on = s == "[dependencies]"
            continue
        m = re.match(r"^([A-Za-z0-9_-]+)\s*=", s)
        if on and m:
            names.add(m.group(1))
    return names


def crate_of(path):
    """(crate root file, manifest) of a product file."""
    for d in CRATE_DIRS:
        if path.startswith(d + "/src/"):
            return d + "/src/lib.rs", d + "/Cargo.toml"
    if path in ROOTS:
        return ROOTS[path], "Cargo.toml"
    return "src/lib.rs", "Cargo.toml"


def module_files(tree):
    """{file: status} for src/** and crates/*/src/**: product, test_only, gated or unreachable."""
    status = {}

    def child(parent, name, path):
        """The file a `mod name;` in parent names."""
        base = parent.rsplit("/", 1)[0]
        stem = parent.rsplit("/", 1)[1][:-3]
        if path:
            return [f"{base}/{path}"]
        d = base if stem in ("mod", "lib", "main") else f"{base}/{stem}"
        return [f"{d}/{name}.rs", f"{d}/{name}/mod.rs"]

    def walk(f, st):
        """Mark f and its children with status st; the least restricted reach wins."""
        rank = {"product": 0, "gated": 1, "test_only": 2}
        if f not in tree:
            return
        if f in status and rank[status[f]] <= rank[st]:
            return
        status[f] = st
        p = parse(tree[f])
        if p["file_test"]:
            status[f] = "test_only"
            st = "test_only"
        for name, path, gated in p["mods"]:
            for c in child(f, name, path):
                walk(c, st if not gated or st == "test_only" else "gated")
        for name, path, _ in p["test_mods"]:
            for c in child(f, name, path):
                walk(c, "test_only")
    roots = ["src/lib.rs", "src/main.rs", "src/bin/rivet-mcp.rs"] + [d + "/src/lib.rs" for d in CRATE_DIRS]
    for r in roots:
        walk(r, "product")
    for f in tree:
        if f.endswith(".rs") and (f.startswith("src/") or f.startswith("crates/")) and f not in status:
            status[f] = "unreachable"
    return status


def scanned(guard, path):
    """True when the OLD guard reads path."""
    if guard in ("G1", "G4", "G5"):
        return path.endswith(".rs") and (path.startswith("src/") or path.startswith("crates/"))
    if guard == "G2":
        return path.endswith(".rs") and (path.startswith("src/") or path.startswith("crates/")) and path != "crates/rivet-core/src/secret.rs"
    if guard == "G3":
        return path.endswith(".rs") and (path.startswith("tests/live/") or path.startswith("tests/common/"))
    return False


def sites(text):
    """Non-test, non-macro, non-const fns with a body, in source order, with their occurrence index."""
    seen, out = {}, []
    for f in parse(text)["fns"]:
        if f["test"] or f["macro"]:
            continue
        n = seen.get(f["name"], 0)
        seen[f["name"]] = n + 1
        out.append({"name": f["name"], "occ": n, "body": f["body"], "cfg": [a for a in f["attrs"] if a.startswith("cfg")]})
    return out


def line_of(text, offset):
    """1-based line of a character offset."""
    return text.count("\n", 0, offset) + 1


def block(lines):
    """The plant block text inserted right after a body brace."""
    return "\n{\n" + "".join("    " + x + "\n" for x in lines) + "}"


def generate(repo, old, new):
    """Every case and the unscanned-file records for the two shas."""
    told, tnew = read_tree(repo, old), read_tree(repo, new)
    st_old = module_files(told)
    dep_old = {m: deps(told, m) for m in ["Cargo.toml"] + [d + "/Cargo.toml" for d in CRATE_DIRS]}
    dep_new = {m: deps(tnew, m) for m in dep_old}
    records = []
    for g in sorted(GUARDS):
        for f in sorted(told):
            if f.endswith(".rs") and not scanned(g, f):
                records.append({"kind": "unscanned", "guard": g, "file": f})
    for g in sorted(GUARDS):
        n_sites = 0
        for f in sorted(told):
            if scanned(g, f) and st_old.get(f) != "test_only":
                n_sites += len(sites(told[f]))
        records.append({"kind": "site_universe", "guard": g, "fns": n_sites})
    for f in sorted(told):
        if not f.startswith("tests/") or not scanned("G3", f):
            continue
        records.append({"kind": "no_compiling_spelling", "guard": "G3", "file": f, "fns": len(sites(told[f])),
                        "reason": "set_var is unsafe in edition 2024 and every test crate root that compiles tests/live and tests/common has #![forbid(unsafe_code)]"})
    cases, n = [], 0
    for f in sorted(told):
        if not (f.startswith("src/") or f.startswith("crates/")) or not f.endswith(".rs"):
            continue
        if st_old.get(f) == "test_only":
            continue
        s_old = sites(told[f])
        if not s_old:
            continue
        s_new = {(x["name"], x["occ"]): x for x in sites(tnew[f])} if f in tnew else {}
        root, manifest = crate_of(f)
        pairs = []
        for item in ITEMS:
            spec = ITEMS[item]
            if not scanned(spec["guard"], f):
                continue
            if spec["dep"] and spec["dep"] not in dep_old[manifest]:
                continue
            for sp in sorted(templates(item, "x", "y")):
                pairs.append((item, sp))
        for k, (item, sp) in enumerate(pairs + [(it, "lookalike") for it in ITEMS if any(p[0] == it for p in pairs)]):
            n += 1
            cid = ("k" if sp == "lookalike" else "c") + f"{n:05d}"
            p = f"__parity_{cid}"
            fac = f"__parity_facade_{cid}"
            site = s_old[k % len(s_old)]
            if sp == "lookalike":
                lines, prim = LOOKALIKES[item](p)
            else:
                lines, prim = templates(item, p, fac)[sp]
            text = block(lines)
            facade = None
            if sp == "facade_reexport":
                facade = {"file": root, "text": f"\n#[doc(hidden)]\npub mod {fac} {{\n    pub use {ITEMS[item]['reexport']};\n}}\n"}
            spec = ITEMS[item]
            nsite = s_new.get((site["name"], site["occ"]))
            base_old = line_of(told[f], site["body"])
            case = {
                "id": cid, "kind": "control" if sp == "lookalike" else "case", "file": f, "fn": site["name"], "occ": site["occ"],
                "item": item, "spelling": sp, "guard": spec["guard"], "lint": spec["lint"], "crate_root": root,
                "module_status": st_old.get(f, "unreachable"), "fn_cfg": site["cfg"], "plant": text, "facade": facade, "plant_lines": len(lines) + 2,
                "primary": prim + 2, "old_offset": site["body"], "old_line": base_old + prim + 2,
                "new_offset": nsite["body"] if nsite else None,
                "new_line": line_of(tnew[f], nsite["body"]) + prim + 2 if nsite else None,
                "new_dep_missing": bool(spec["dep"] and spec["dep"] not in dep_new[manifest]),
            }
            cases.append(case)
    return records, cases


def main():
    """Write cases.jsonl for --old and --new."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=".")
    ap.add_argument("--old", required=True)
    ap.add_argument("--new", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    old = git(a.repo, "rev-parse", a.old).decode().strip()
    new = git(a.repo, "rev-parse", a.new).decode().strip()
    records, cases = generate(a.repo, old, new)
    with open(a.out, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps({"kind": "meta", "old": old, "new": new, "guards": GUARDS}, sort_keys=True) + "\n")
        for r in records:
            fh.write(json.dumps(r, sort_keys=True) + "\n")
        for c in cases:
            fh.write(json.dumps(c, sort_keys=True) + "\n")
    print(f"{len(cases)} cases, {sum(c['kind'] == 'control' for c in cases)} controls", file=sys.stderr)


if __name__ == "__main__":
    main()
