"""A CI `run:` read as shell: every command it executes as a word list, with what it hands to a shell, `eval`, `make` or a script file read too.

Quoting, `$(...)`, backticks, heredocs, here-strings, pipes into a shell, wrappers (`sudo`, `env -S`, `timeout`, `xargs`), `-c` bodies,
`for` loops and `NAME=value` assignments are read; whatever cannot be read is returned as a note, never skipped.

    python3 -m dev.release_oracle.ci_shell --self-test
"""

from __future__ import annotations

import itertools
import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import NamedTuple

from .ci_make import makefile, make_expand
from .core import ROOT

MASK = {"$": "\ue000", "`": "\ue001"}
UNMASK = {v: k for k, v in MASK.items()}
MAX_DEPTH = 8
MAX_ALTERNATIVES = 64
SHELLS = {"sh", "bash", "zsh", "dash", "ksh"}
EXPORTS = {"export", "declare", "local", "readonly", "typeset"}
TEXT = {"echo", "printf", ":"}
GRAMMAR = {"if", "then", "do", "else", "elif", "while", "until", "!", "{", "}", "done", "fi", "esac", "in", "select"}
SKIPPED = {"case", "function"}
SOURCES = {"source", "."}
INTERPRETERS = {"node", "ruby", "perl", "pwsh", "powershell", "php", "deno", "bun"}
WRAPPERS = {
    "sudo": {"-u", "-g", "-h", "-p", "-C", "-D", "-R", "-T", "-U", "--user", "--group"},
    "env": {"-u", "-C", "--unset", "--chdir"},
    "time": {"-f", "-o", "--format", "--output"},
    "timeout": {"-s", "-k", "--signal", "--kill-after"},
    "nohup": set(),
    "exec": {"-a"},
    "command": set(),
    "nice": {"-n"},
    "ionice": {"-c", "-n", "-p"},
    "setsid": set(),
    "stdbuf": {"-i", "-o", "-e"},
    "xargs": {"-I", "-n", "-P", "-d", "-L", "-s", "-E", "-a"},
    "watch": {"-n", "-d"},
    "flock": {"-w", "-E"},
    "unbuffer": set(),
}
OPS = ";&|()<>"
PYTHON = re.compile(r"^python[0-9.]*$")
ASSIGN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\+?=")
VAR = re.compile(r"\$(?:\{(\w+)\}|(\w+))")
SPAWNS = re.compile(r"subprocess|os\.(?:system|popen|exec|spawn)|Popen|child_process|\bspawn|\bexec\(|\bsystem\(|\bsh\b|`")
CONTAINER_WORD = re.compile(r"\b(?:docker|podman|nerdctl|compose)\b")


class Tok(NamedTuple):
    """One lexed token: `word` (quotes removed), `op` (a run of `;&|()<>` or a newline) or `here` (a heredoc body)."""

    kind: str
    text: str
    quoted: bool


class Cmd(NamedTuple):
    """One executed command: its words (empty for a note) and the note saying what could not be read."""

    words: tuple[str, ...]
    note: str = ""


@dataclass
class Simple:
    """One simple command of a script: its word tokens, its heredoc and here-string, and the command it reads through a pipe."""

    words: list[Tok] = field(default_factory=list)
    here: tuple[str, bool] | None = None
    herestr: str | None = None
    pipe_in: Simple | None = None
    wants_here: bool = False


def mask(text: str) -> str:
    """`text` with each literal `$` and backtick replaced by a private character, so no later pass expands it."""
    return "".join(MASK.get(c, c) for c in text)


def unmask(text: str) -> str:
    """The inverse of `mask`."""
    return "".join(UNMASK.get(c, c) for c in text)


def balanced(s: str, i: int, open_: str, close: str) -> int:
    """The index just past the `close` that matches the `open_` at `s[i]`, quotes and nested pairs skipped; ValueError when none does."""
    depth, j, n = 0, i, len(s)
    while j < n:
        c = s[j]
        if c == "\\":
            j += 2
            continue
        if c in "'\"":
            end = s.find(c, j + 1)
            while c == '"' and end > 0 and s[end - 1] == "\\":
                end = s.find(c, end + 1)
            j = n if end < 0 else end + 1
            continue
        depth += c == open_
        if c == close:
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    raise ValueError(f"unbalanced {open_}")


def _single(s: str, i: int) -> tuple[str, int]:
    """The text of the single-quoted string at `s[i]` with its `$` and backticks masked, and the index after it."""
    end = s.find("'", i + 1)
    if end < 0:
        raise ValueError("unbalanced ' quote")
    return mask(s[i + 1:end]), end + 1


def _double(s: str, i: int) -> tuple[str, int]:
    """The text of the double-quoted string at `s[i]`, its `$(...)`, `${...}` and backticks kept live, and the index after it."""
    out, j, n = [], i + 1, len(s)
    while j < n:
        c = s[j]
        if c == '"':
            return "".join(out), j + 1
        if c == "\\" and j + 1 < n and s[j + 1] in '"\\$`\n':
            out.append("" if s[j + 1] == "\n" else MASK.get(s[j + 1], s[j + 1]))
            j += 2
        elif s.startswith("$(", j) or s.startswith("${", j):
            end = balanced(s, j + 1, s[j + 1], ")" if s[j + 1] == "(" else "}")
            out.append(s[j:end])
            j = end
        elif c == "`":
            end = s.find("`", j + 1)
            if end < 0:
                raise ValueError("unbalanced ` quote")
            out.append(f"$({s[j + 1:end]})")
            j = end + 1
        else:
            out.append(c)
            j += 1
    raise ValueError('unbalanced " quote')


def _heredoc(s: str, i: int, delim: str, strip: bool) -> tuple[str, int]:
    """The body of a heredoc whose lines start at `s[i]` and end at the line `delim`, and the index after that line."""
    lines, j = [], i
    while j <= len(s):
        end = s.find("\n", j)
        line = s[j:] if end < 0 else s[j:end]
        j = len(s) + 1 if end < 0 else end + 1
        if (line.lstrip("\t") if strip else line) == delim:
            return "\n".join(lines), min(j, len(s))
        lines.append(line)
    raise ValueError(f"heredoc `{delim}` is never closed")


class _Lexer:
    """Splits a script into tokens; the state is the word being built and the heredocs waiting for the next newline."""

    def __init__(self, script: str) -> None:
        self.s, self.i, self.toks = script, 0, []
        self.word: list[str] = []
        self.have = self.quoted = False
        self.pending: list[tuple[str, bool, bool]] = []
        self.delim: tuple[bool] | None = None

    def flush(self) -> None:
        """Ends the word being built; a word after `<<` becomes a pending heredoc delimiter."""
        if not self.have:
            return
        text = "".join(self.word)
        if self.delim is not None:
            self.pending.append((text, self.delim[0], self.quoted))
            self.delim = None
        self.toks.append(Tok("word", text, self.quoted))
        self.word, self.have, self.quoted = [], False, False

    def op(self) -> None:
        """Reads the operator run at the cursor; a lone digit word before a redirect is a file descriptor and is dropped."""
        s, i, c = self.s, self.i, self.s[self.i]
        if c in "<>" and self.have and not self.quoted and "".join(self.word).isdigit():
            self.word, self.have = [], False
        self.flush()
        j = i + 1
        while c not in "()" and j < len(s) and s[j] in ";&|<>":
            j += 1
        text = s[i:j]
        self.toks.append(Tok("op", text, False))
        if text in ("<<", "<<-"):
            self.delim = (text == "<<-",)
        self.i = j

    def newline(self) -> None:
        """Reads a newline, and the heredoc bodies that were waiting for it."""
        self.flush()
        self.i += 1
        for delim, strip, quoted in self.pending:
            body, self.i = _heredoc(self.s, self.i, delim, strip)
            self.toks.append(Tok("here", body, quoted))
        self.pending = []
        self.toks.append(Tok("op", "\n", False))

    def step(self) -> None:
        """Reads one piece at the cursor into the current word or the token list."""
        s, i = self.s, self.i
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            if s[i + 1] != "\n":
                self.word.append(MASK.get(s[i + 1], s[i + 1]))
                self.have = self.quoted = True
            self.i += 2
        elif c in "'\"":
            text, self.i = (_single if c == "'" else _double)(s, i)
            self.word.append(text)
            self.have = self.quoted = True
        elif c == "$" and s[i + 1:i + 2] in ("(", "{"):
            end = balanced(s, i + 1, s[i + 1], ")" if s[i + 1] == "(" else "}")
            self.word.append(s[i:end])
            self.have, self.i = True, end
        elif c == "`":
            end = s.find("`", i + 1)
            if end < 0:
                raise ValueError("unbalanced ` quote")
            self.word.append(f"$({s[i + 1:end]})")
            self.have, self.i = True, end + 1
        elif c == "#" and not self.have:
            nl = s.find("\n", i)
            self.i = len(s) if nl < 0 else nl
        elif c == "\n":
            self.newline()
        elif c in " \t\r":
            self.flush()
            self.i += 1
        elif c in OPS:
            self.op()
        else:
            self.word.append(c)
            self.have, self.i = True, i + 1


def lex(script: str) -> list[Tok]:
    """The tokens of `script`; ValueError for an unbalanced quote, substitution or heredoc."""
    lx = _Lexer(script)
    while lx.i < len(script):
        lx.step()
    lx.flush()
    return lx.toks


def parse(toks: list[Tok]) -> list[Simple]:
    """The simple commands of the tokens, redirect targets dropped, heredocs and here-strings attached, pipe sources linked."""
    out: list[Simple] = []
    cur, skip, herestr, awaiting, piped = Simple(), False, False, [], None
    paren, chain = 0, 0
    for t in toks:
        if t.kind == "here":
            if awaiting:
                awaiting.pop(0).here = (t.text, t.quoted)
        elif t.kind == "word":
            if herestr:
                cur.herestr, herestr = t.text, False
            elif skip:
                skip = False
            else:
                cur.words.append(t)
        else:
            if skip and t.text in ("(", ")"):
                skip = False
            if t.text == "(":
                paren += 1
            elif t.text == ")" and paren == 0:
                case_head = cur if cur.words and cur.words[0].text == "case" else None
                out[chain:] = [c for c in out[chain:] if c.words and c.words[0].text == "case"]
                cur = Simple()
                out += [case_head] if case_head else []
                piped = None
                chain = len(out)
                continue
            elif t.text == ")":
                paren -= 1
            if t.text in ("<<", "<<-"):
                cur.wants_here = True
                awaiting.append(cur)
                skip = True
            elif t.text == "<<<":
                herestr = True
            elif t.text not in ("(", ")") and ("<" in t.text or ">" in t.text):
                skip = True
            else:
                if cur.words or cur.here or cur.herestr:
                    out.append(cur)
                    piped = cur if t.text in ("|", "|&") else None
                elif t.text not in ("|", "|&", "\n"):
                    piped = None
                cur = Simple(pipe_in=piped)
                chain = chain if t.text in ("|", "|&") else len(out)
    if cur.words or cur.here or cur.herestr:
        out.append(cur)
    return out


def spans(text: str) -> list[str]:
    """The scripts inside each live `$(...)` of `text` (arithmetic `$((...))` is not a command), nested ones inside their parent."""
    out, i = [], 0
    while True:
        i = text.find("$(", i)
        if i < 0:
            return out
        end = balanced(text, i + 1, "(", ")")
        if not text.startswith("$((", i):
            out.append(text[i + 2:end - 1])
        i = end


def name_text(word: str) -> str:
    """The final path component of `word` with each expansion in it written as a NUL; expansions before the last `/` are dropped."""
    out, i = [], 0
    while i < len(word):
        if word.startswith("${{", i):
            i = word.index("}}", i) + 2
            out.append("\0")
        elif word.startswith("$(", i) or word.startswith("${", i):
            i = balanced(word, i + 1, word[i + 1], ")" if word[i + 1] == "(" else "}")
            out.append("\0")
        elif word[i] == "$":
            m = re.match(r"\$(\w+|[@*#?!$-])", word[i:])
            i += m.end() if m else 1
            out.append("\0")
        else:
            out.append(word[i])
            i += 1
    return "".join(out).rsplit("/", 1)[-1]


def literal_name(word: str) -> str | None:
    """The command name `word` spells out, the text after its last `/` with any expansion before it ignored; None when an expansion is part of the name."""
    name = name_text(word)
    return None if "\0" in name or not name else name


def inert_prefix(word: str, special: set[str]) -> bool:
    """Whether a name an expansion completes starts with literal text no name in `special` (and no `python*`) starts with, so it can only be some other binary."""
    name = name_text(word)
    prefix = name.split("\0")[0]
    return bool(prefix) and not prefix.startswith("python") and not any(s.startswith(prefix) for s in special)


def split_head(words: list[str]) -> tuple[int, str | None]:
    """(index of the word naming what runs, the `env -S` script): past each wrapper and its options; index -1 when `env -S` carries the command."""
    i = 0
    while i < len(words):
        name = os.path.basename(words[i])
        if name not in WRAPPERS:
            return i, None
        i += 1
        while i < len(words):
            w = words[i]
            if name == "env" and ASSIGN.match(w):
                i += 1
            elif name == "env" and w in ("-S", "--split-string") and i + 1 < len(words):
                return -1, words[i + 1]
            elif name == "env" and (w.startswith("--split-string=") or (w.startswith("-S") and len(w) > 2)):
                return -1, w.split("=", 1)[1] if w.startswith("--") else w[2:]
            elif w.startswith("-") and w != "-":
                i += 2 if w in WRAPPERS[name] else 1
            else:
                break
        i += name == "timeout"
    return len(words), None


def pure(inner: str, env: dict[str, tuple[str, ...]]) -> str | None:
    """The text a `$(...)` of `basename`, `dirname`, `echo` or `cd D && pwd` stands for, None for any other command."""
    simples = parse(lex(inner))
    cmds = [[w for t in sm.words for w in alternatives(t, env)[0]] for sm in simples]
    if len(cmds) == 1 and cmds[0][:1] in (["basename"], ["dirname"]) and len(cmds[0]) == 2:
        head, tail = os.path.split(cmds[0][1].rstrip("/"))
        return tail if cmds[0][0] == "basename" else head or "."
    if len(cmds) == 1 and cmds[0][:1] == ["echo"]:
        return " ".join(cmds[0][1:])
    if len(cmds) == 2 and cmds[0][:1] == ["cd"] and len(cmds[0]) == 2 and cmds[1] == ["pwd"]:
        return cmds[0][1]
    return None


def fold(text: str, env: dict[str, tuple[str, ...]]) -> str:
    """`text` with each top-level `$(...)` that `pure` can evaluate replaced by its value."""
    out, i = [], 0
    while True:
        j = text.find("$(", i)
        if j < 0 or text.startswith("$((", j):
            return "".join(out) + text[i:]
        end = balanced(text, j + 1, "(", ")")
        value = pure(text[j + 2:end - 1], env)
        out.append(text[i:j] + (value if value is not None else text[j:end]))
        i = end


def alternatives(tok: Tok, env: dict[str, tuple[str, ...]]) -> list[list[str]]:
    """Each way `tok` reads once its bound `$NAME` / `${NAME}` are replaced: a list of word lists (an unquoted expansion splits on blanks); unbound names stay as text."""
    names = sorted({m.group(1) or m.group(2) for m in VAR.finditer(tok.text)} & set(env))
    if not names:
        return [[unmask(fold(tok.text, env))]]
    out = []
    for combo in itertools.product(*(env[n] for n in names)):
        bound = dict(zip(names, combo))
        text = fold(VAR.sub(lambda m: bound.get(m.group(1) or m.group(2), m.group(0)), tok.text), env)
        out.append([unmask(w) for w in ([text] if tok.quoted else text.split()) or [""]])
    return out


def _bind(word: Tok, env: dict[str, tuple[str, ...]]) -> None:
    """Records `NAME=value` in `env`, the value as every alternative it can read as."""
    name, value = word.text.split("=", 1)
    added = tuple(" ".join(ws) for ws in alternatives(Tok("word", value, word.quoted), env))
    if name.endswith("+"):
        name = name[:-1]
        added = tuple(a + b for a in env.get(name, ("",)) for b in added)
    env[name] = added


def _stdin(simple: Simple, env: dict[str, tuple[str, ...]]) -> tuple[str | None, bool]:
    """(the text a command reads on stdin, whether stdin is a pipe from a program the guard cannot read): a heredoc, a here-string or an `echo`/`printf`."""
    if simple.here:
        return simple.here[0], False
    if simple.herestr is not None:
        return " ".join(alternatives(Tok("word", simple.herestr, True), env)[0]), False
    src = simple.pipe_in
    if src is None:
        return None, False
    words = [w for t in src.words for w in alternatives(t, env)[0]]
    if words and os.path.basename(words[0]) in TEXT:
        return " ".join(w for w in words[1:] if not w.startswith("-") or " " in w), False
    return None, True


def repo_file(path: str) -> Path | None:
    """The file of the checkout `path` names (a leading `./` or the workspace variable dropped), None when it is not one."""
    rel = re.sub(r"^(?:\$GITHUB_WORKSPACE/|\$\{GITHUB_WORKSPACE\}/|\./)+", "", path)
    p = (ROOT / rel).resolve()
    return p if p.is_file() and ROOT in p.parents else None


def interpreter_note(text: str) -> str:
    """The note for inline interpreter code that spawns a process and names a container tool, empty otherwise."""
    if CONTAINER_WORD.search(text) and SPAWNS.search(text):
        return "inline interpreter code spawns a process and names a container tool; the guard reads shell only"
    return ""


def _shell(rest: list[str], stdin: tuple[str | None, bool], env: dict[str, tuple[str, ...]], depth: int) -> list[Cmd]:
    """The commands a shell given `rest` runs: its `-c` body, its script file, or what it reads on stdin."""
    j, reads_stdin = 0, False
    while j < len(rest):
        w = rest[j]
        if w == "--":
            j += 1
            break
        if w in ("-o", "+o", "-O", "+O"):
            j += 2
        elif w.startswith("--"):
            j += 1
        elif re.fullmatch(r"[-+][A-Za-z]+", w):
            if w[0] == "-" and "c" in w:
                return commands(rest[j + 1], env, depth + 1) if j + 1 < len(rest) else [Cmd((), "a shell `-c` has no script")]
            reads_stdin |= w[0] == "-" and "s" in w
            j += 1
        else:
            break
    if j < len(rest) and not reads_stdin:
        return _file(rest[j], rest[j + 1:], env, depth)
    if stdin[0] is not None:
        return commands(stdin[0], env, depth + 1)
    return [Cmd((), "a shell reads a script from a pipe the guard cannot read")] if stdin[1] else []


def _file(path: str, args: list[str], env: dict[str, tuple[str, ...]], depth: int) -> list[Cmd]:
    """The commands of the script file `path` of the checkout run with `args` as `$1`...; a note when it is not a file of the tree."""
    p = repo_file(path)
    if p is None:
        return [Cmd((), f"the script `{path}` is not a file of the tree")]
    return commands(p.read_text(), {**env, **{str(k): (a,) for k, a in enumerate(args, 1)}}, depth + 1)


def _make(rest: list[str], env: dict[str, tuple[str, ...]], depth: int) -> list[Cmd]:
    """The commands of the recipes (and their prerequisites' recipes) of the targets `make` is given; `NAME=value` words override the Makefile's variables."""
    variables, rules = makefile()
    targets = []
    skip = False
    for w in rest:
        if skip:
            skip = False
        elif w in ("-f", "-C", "-j", "--file", "--directory", "--jobs"):
            skip = True
        elif w.startswith("-"):
            continue
        elif ASSIGN.match(w):
            variables[w.split("=", 1)[0]] = w.split("=", 1)[1].replace("$", "$$")
        else:
            targets.append(w)
    out: list[Cmd] = []
    seen: set[str] = set()

    def run(target: str, level: int) -> None:
        """Appends the recipe of `target` after its prerequisites'."""
        if target in seen:
            return
        seen.add(target)
        if target not in rules or level > MAX_DEPTH:
            out.append(Cmd((), f"the make target `{target}` is not a rule of the Makefile"))
            return
        for pre in rules[target][0]:
            run(pre, level + 1)
        for line in rules[target][1]:
            dropped: list[str] = []
            text = re.sub(r"(?m)^\s*[@\-+]+", "", make_expand(line, variables, 0, dropped))
            out.extend(commands(text, env, depth + 1))
            out.extend(commands("true " + " ".join(dropped), env, depth + 1) if dropped else [])

    for t in targets or ["all"]:
        run(t, 0)
    return out


def _inner(words: list[str], simple: Simple, env: dict[str, tuple[str, ...]], depth: int) -> list[Cmd]:
    """The commands a command hands on: the script of a shell, `eval`, `source`, `env -S`, `make` or a script file, inline interpreter code as a note."""
    head, body = split_head(words)
    if body is not None:
        return commands(body, env, depth + 1)
    if head >= len(words):
        return []
    name, rest = os.path.basename(words[head]), words[head + 1:]
    stdin = _stdin(simple, env)
    if name in SHELLS:
        return _shell(rest, stdin, env, depth)
    if name == "eval":
        return commands(" ".join(rest), env, depth + 1)
    if name == "trap" and rest and not rest[0].startswith("-"):
        return commands(rest[0], env, depth + 1)
    if name in SOURCES and rest:
        return _file(rest[0], rest[1:], env, depth)
    if name == "make":
        return _make(rest, env, depth)
    if name == "alias" and any("=" in w for w in rest):
        return [Cmd((), "a shell alias hides the command it names")]
    run = next((k for k in range(head, len(words)) if PYTHON.match(os.path.basename(words[k])) or os.path.basename(words[k]) in INTERPRETERS), None)
    if run is not None:
        args = words[run + 1:]
        code = next((args[k + 1] for k, w in enumerate(args[:-1]) if w in ("-c", "-e", "-p", "--eval", "-Command")), None)
        text = code if code is not None else (stdin[0] if "-" in args or not args else None)
        note = interpreter_note(text) if text else ""
        return [Cmd((), note)] if note else []
    if "/" in words[head] and name.endswith(".sh") and repo_file(words[head]):
        return _file(words[head], rest, env, depth)
    return []


def _read(simple: Simple, env: dict[str, tuple[str, ...]], depth: int) -> list[Cmd]:
    """The commands one simple command stands for: its substitutions, its expanded words, and what those hand on."""
    out: list[Cmd] = []
    texts = [t.text for t in simple.words] + ([simple.herestr] if simple.herestr else []) + ([simple.here[0]] if simple.here and not simple.here[1] else [])
    for text in texts:
        for inner in spans(text):
            out += commands(unmask(inner), env, depth + 1)
    words = list(simple.words)
    while words and words[0].text in GRAMMAR:
        words.pop(0)
    while words and ASSIGN.match(words[0].text):
        _bind(words.pop(0), env)
    if not words or words[0].text in SKIPPED:
        return out
    if words[0].text in EXPORTS:
        for w in words[1:]:
            if ASSIGN.match(w.text):
                _bind(w, env)
        return out
    if words[0].text == "for" and len(words) > 2 and words[2].text == "in":
        env[words[1].text] = tuple(dict.fromkeys(" ".join(a) for t in words[3:] for a in alternatives(t, env)))
        return out
    combos = [alternatives(t, env) for t in words]
    if len(list(itertools.islice(itertools.product(*combos), MAX_ALTERNATIVES + 1))) > MAX_ALTERNATIVES:
        return out + [Cmd((), "a command reads as too many alternatives")]
    for combo in itertools.product(*combos):
        flat = [w for ws in combo for w in ws]
        if flat and os.path.basename(flat[0]) not in TEXT:
            out.append(Cmd(tuple(flat)))
        out += _inner(flat, simple, env, depth)
    return out


def commands(script: str, env: dict[str, tuple[str, ...]] | dict[str, str] | None = None, depth: int = 0) -> list[Cmd]:
    """Every command `script` executes, in order, with what it hands to other shells read too; `env` binds variables."""
    if depth > MAX_DEPTH:
        return [Cmd((), "scripts nest too deep to read")]
    bound = {k: (v,) if isinstance(v, str) else tuple(v) for k, v in (env or {}).items()}
    out: list[Cmd] = []
    for simple in parse(lex(script)):
        out += _read(simple, bound, depth)
    return out


def self_test() -> None:
    """Each way of hiding a command in a script is read as the shell runs it."""
    def words(script: str, env: dict | None = None) -> list[tuple[str, ...]]:
        return [c.words for c in commands(script, env) if c.words]

    def notes(script: str) -> list[str]:
        return [c.note for c in commands(script) if c.note]

    assert words("docker compose up -d mysql") == [("docker", "compose", "up", "-d", "mysql")]
    assert ("docker", "compose", "up") in words("bash <<EOF\ndocker compose up\nEOF\n")
    assert ("docker", "compose", "up") in words("bash -s <<'EOF'\ndocker compose up\nEOF\n")
    assert ("docker", "compose", "up") in words('bash <<< "docker compose up"')
    assert ("docker", "compose", "up") in words('echo "docker compose up" | bash')
    assert ("docker", "compose", "up") in words("printf 'docker compose up' | sh")
    assert ("docker", "compose", "up") in words("bash --norc -c 'docker compose up'")
    assert ("docker", "compose", "up") in words("sudo -u root bash -c 'docker compose up'")
    assert ("docker", "compose", "up") in words("env -S 'docker compose up'")
    assert ("docker", "compose", "up") in words("dash -c 'docker compose up'")
    assert ("docker", "compose", "up") in words('x="$(docker compose up)"') and ("docker", "compose", "up") in words("x=`docker compose up`")
    assert ("docker", "compose", "up") in words('DC="docker compose"; $DC up') and ("docker", "compose", "up") in words('export DC="docker compose"\n${DC} up')
    assert ("docker", "compose", "up") in words("for s in a; do docker compose up; done") and ("a",) in words('for s in a b; do "$s"; done')
    assert [w for w in words('for s in a b; do "$s" x; done') if w[0] in "ab"] == [("a", "x"), ("b", "x")]
    assert words("echo docker compose up") == [] and words("cat <<EOF >> out\ndocker compose up\nEOF\n") == [("cat",)]
    assert ("docker", "compose", "up") in words("cat <<EOF\n$(docker compose up)\nEOF\n") and words("cat <<'EOF'\n$(docker compose up)\nEOF\n") == [("cat",)]
    assert words("echo '$(docker compose up)'") == [] and ("docker", "compose", "up") in words('echo "$(docker compose up)"')
    assert words("docker compose up 2>&1 | tee x") == [("docker", "compose", "up"), ("tee", "x")]
    assert ("docker", "compose", "up") in words("true && docker compose up || true") and ("docker", "compose", "up") in words("(docker compose up)")
    assert notes("curl x | sh") and notes("bash nope.sh") and notes("alias dc='docker compose'")
    assert not notes("bash <<EOF\ntrue\nEOF\n") and not notes("python3 -c 'print(\"docker compose up\")'")
    assert notes("python3 -c \"import subprocess; subprocess.run(['docker','compose','up'])\"") and notes("python3 - <<EOF\nimport os; os.system('docker compose up')\nEOF\n")
    assert split_head(["sudo", "-E", "timeout", "5", "docker"]) == (4, None) and split_head(["env", "A=1", "-i", "x"]) == (3, None)
    assert literal_name("$GITHUB_WORKSPACE/target/release/rivet") == "rivet" and literal_name("${{ github.workspace }}/x/cargo") == "cargo"
    assert literal_name("$DC") is None and literal_name("$(which docker)") is None and literal_name("$@") is None and literal_name("docker") == "docker"
    assert ("docker", "compose", "up") in words("trap 'docker compose up' EXIT") and pure('dirname "a/b/c"', {}) == "a/b" and pure("ls", {}) is None
    assert [n for n in notes("make no-such-target") if "no-such-target" in n]
    try:
        commands("echo 'x")
    except ValueError:
        pass
    else:
        raise AssertionError("an unbalanced quote must be refused")
    self_test_reads()
    print("ci_shell self-test ok")


def self_test_reads() -> None:
    """Appended words, case patterns, make functions and expansion-built names are read as the shell and make read them."""
    def words(script: str) -> list[tuple[str, ...]]:
        return [c.words for c in commands(script) if c.words]

    variables, rules = makefile()
    assert variables and "test-live" in rules and make_expand("$(UNKNOWN_VAR) x $$y", {}) == "$UNKNOWN_VAR x $y"
    assert any("nextest" in c.words for c in commands("make test-live") if c.words), "a make target's recipe is not read"
    assert [w[0] for w in words('refs=""\nrefs+=" a"\nx ${refs}')] == ["x"]
    assert words('case "$g" in\n  *"${w}") ;;\n  a|b) echo hi ;;\n  *) exit 1 ;;\nesac') == [("exit", "1")]
    assert not [w for w in words('case "$g" in\n  *"${w}") ;;\n  *) true ;;\nesac') if w[0].startswith("*")]
    assert ("docker", "compose", "up") in words('case "$X" in a) docker compose up ;; esac')
    special = {"docker", "bash"}
    assert inert_prefix("rivet-v1-$T", special) and inert_prefix("./tools/mybin-$T", special)
    assert not inert_prefix("dock$X", special) and not inert_prefix("$X", special) and not inert_prefix("bas$X", special)
    assert make_expand("$(call F,a)", {"F": "x $(1)"}, 0, []) == "x a"


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        sys.exit("usage: python3 -m dev.release_oracle.ci_shell --self-test")
