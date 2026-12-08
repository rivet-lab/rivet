#!/usr/bin/env python3
"""Reads which commands of a shell script have an exit status proven to reach the script's: a narrow grammar, every other shape is refused."""

from __future__ import annotations

import dataclasses
import re
import shlex
from collections.abc import Sequence

SEPARATORS = frozenset(";&|()\n")
KEYWORDS = frozenset({"do", "then", "else", "elif", "if", "while", "until", "!", "time", "export"})
OPERATOR = re.compile(r"&&|\|\||;;|[|&;()\n]")
OPENERS = frozenset({"for", "select", "case", "{", "function"})
CLOSERS = frozenset({"fi", "done", "esac", "}"})
DYNAMIC = frozenset({"trap", "eval", "source", "exec", "alias", "function"})
OPTION_NAMES = frozenset({"errexit", "pipefail", "nounset", "xtrace"})
EXIT_CODE = re.compile(r"[0-9]{1,3}")
NAME = re.compile(r"[A-Za-z_]\w*")
NOT_READ = "its place in the script is not read: it is not a plain top-level command"


class LaneError(ValueError):
    """A selector or script this module cannot read: the check refuses instead of skipping."""


@dataclasses.dataclass(frozen=True)
class Cmd:
    """One shell command: its words, and why its exit status is not known to reach the script's (None when it is)."""

    words: tuple[str, ...]
    problem: str | None = None


@dataclasses.dataclass(frozen=True)
class Shell:
    """How a script is run: whether a failing command stops it, whether `PIPESTATUS` exists, and why the shell is not read."""

    errexit: bool
    pipestatus: bool
    problem: str | None = None


STEP_SHELL = Shell(True, True)
RECIPE_SHELL = Shell(False, False)


def shell_of(name: str) -> Shell:
    """The shell a `run:` step starts: GitHub's default and `bash` are `bash -e`, `sh` is `sh -e` without `PIPESTATUS`; any other shell is not read."""
    if name in ("", "bash"):
        return STEP_SHELL
    if name == "sh":
        return Shell(True, False)
    return Shell(True, False, f"shell `{name}`: how it ends on a failing command is not read")


@dataclasses.dataclass(frozen=True)
class Item:
    """One shell chunk: the separator before it, the keywords stripped from its front and its words."""

    sep: str
    kws: tuple[str, ...]
    words: tuple[str, ...]

    @property
    def op(self) -> str:
        """The operator that joins this chunk to the one before it (`&&` of `&&\\n`), empty for the first."""
        found = OPERATOR.search(self.sep)
        return found[0] if found else ""

    @property
    def parens(self) -> int:
        """How many groups this chunk opens minus how many it closes."""
        return self.sep.count("(") - self.sep.count(")")


def tokens(text: str) -> list[str]:
    """The shell words of `text` with separators and redirections kept as their own tokens; a quote left open raises LaneError."""
    lex = shlex.shlex(text.replace("\\\n", " "), posix=True, punctuation_chars=";&|()<>\n")
    lex.whitespace_split = True
    lex.whitespace = " \t\r"
    try:
        return list(lex)
    except ValueError as e:
        raise LaneError(f"cannot tokenise a script that mentions cargo, make or nextest: {e}") from e


def chunks_of(toks: Sequence[str]) -> list[tuple[str, list[str]]]:
    """(separator before, words) for each command of the tokens; redirections and their targets are dropped."""
    out: list[tuple[str, list[str]]] = [("", [])]
    skip = 0
    for tok in toks:
        if skip:
            skip -= 1
        elif set(tok) <= SEPARATORS:
            out.append((tok, []))
        elif set(tok) <= SEPARATORS | {"<", ">"}:
            skip = 1
            if out[-1][1] and out[-1][1][-1].isdigit():
                out[-1][1].pop()
        else:
            out[-1][1].append(tok)
    return out


def items_of(toks: Sequence[str]) -> list[Item]:
    """The chunks of the tokens as items, the keywords of each stripped from its front."""
    out: list[Item] = []
    for sep, words in chunks_of(toks):
        kws: list[str] = []
        while words and words[0] in KEYWORDS:
            kws.append(words[0])
            words = words[1:]
        out.append(Item(sep, tuple(kws), tuple(words)))
    return out


def layout(items: Sequence[Item]) -> list[bool] | None:
    """For each item whether it is a plain top-level command (no compound, group or keyword around it); None when the groups do not balance."""
    depth = paren = 0
    out: list[bool] = []
    for it in items:
        paren += it.parens
        head = it.words[:1]
        closes = bool(head) and head[0] in CLOSERS
        depth -= closes
        opens = sum(k in ("if", "while", "until") for k in it.kws) + (bool(head) and head[0] in OPENERS)
        if depth < 0 or paren < 0:
            return None
        out.append(depth == 0 and paren == 0 and not closes and not opens and set(it.kws) <= {"export"})
        depth += opens
    return out if depth == 0 and paren == 0 else None


def set_errexit(words: Sequence[str], errexit: bool) -> bool | None:
    """Whether errexit is on after a `set` of `words` (`-e`, `+e`, `-euo pipefail`, `-o errexit`); None for a form that is not read."""
    args = list(words[1:])
    if not args:
        return None
    i = 0
    while i < len(args):
        w = args[i]
        if not re.fullmatch(r"[-+][A-Za-z]+", w) or not set(w[1:]) <= set("euxo"):
            return None
        on = w[0] == "-"
        errexit = on if "e" in w[1:] else errexit
        if "o" in w[1:]:
            if not w.endswith("o") or i + 1 >= len(args) or args[i + 1] not in OPTION_NAMES:
                return None
            errexit = on if args[i + 1] == "errexit" else errexit
            i += 1
        i += 1
    return errexit


def exit_literal(words: Sequence[str]) -> bool:
    """Whether `words` are `exit N` with N a decimal literal 1..255."""
    return len(words) == 2 and words[0] == "exit" and bool(EXIT_CODE.fullmatch(words[1])) and 1 <= int(words[1]) <= 255


def final_name(items: Sequence[Item]) -> str | None:
    """The variable the script's last command re-raises (`exit "$rc"`, `exit $rc`, `exit ${rc}`), or None."""
    last = max((i for i, it in enumerate(items) if it.words), default=-1)
    if last < 1 or items[last].kws or items[last].op not in (";", "\n") or len(items[last].words) != 2 or items[last].words[0] != "exit":
        return None
    m = re.fullmatch(r"\$(\w+)|\$\{(\w+)\}", items[last].words[1])
    name = (m.group(1) or m.group(2)) if m else ""
    return name if NAME.fullmatch(name) else None


def mentions(items: Sequence[Item], name: str) -> int:
    """How many times a word of the script names the variable `name` in any form, a bare `echo "$name"` apart: it only reads."""
    reads = {("echo", f"${name}"), ("echo", f"${{{name}}}")}
    return sum(len(re.findall(rf"(?<![A-Za-z0-9_]){name}(?![A-Za-z0-9_])", w)) for it in items if tuple(it.words) not in reads for w in it.words)


def script_problem(toks: Sequence[str], items: Sequence[Item], simple: Sequence[bool] | None, shell: Shell, final: int) -> str | None:
    """Why no command of the script is known to keep its status (None when the script is in the grammar): a shell not read, a heredoc, a `trap`, an unread `exit` or `set`."""
    if shell.problem:
        return shell.problem
    if any(t.startswith("<<") for t in toks):
        return "the script holds a heredoc"
    if simple is None:
        return "the script holds a compound or group this module does not read"
    if any("()" in it.sep for it in items) or any(w in DYNAMIC for it in items for w in it.words) or any(it.words[:1] == (".",) for it in items):
        return "the script holds a `trap`, `eval`, `source`, `exec`, `alias` or function definition"
    for i, it in enumerate(items):
        if it.words[:1] == ("exit",) and not exit_literal(it.words) and i != final:
            return "the script holds an `exit` that is not `exit N` (N 1..255) or the final re-raise"
        if it.words[:1] == ("set",) and not (simple[i] and set_errexit(it.words, True) is not None):
            return "the script holds a `set` this module does not read"
    return None


def capture_of(items: Sequence[Item], simple: Sequence[bool], shell: Shell, name: str, i: int) -> bool:
    """Whether the statement after the pipeline holding command `i` captures its status into `name` (`name=$?` after its last member, `name=${PIPESTATUS[k]}` with k its position)."""
    start = i
    while start > 0 and items[start].op == "|":
        start -= 1
    end = i
    while end + 1 < len(items) and items[end + 1].op == "|":
        end += 1
    if not all(simple[start : end + 1]) or items[start].op not in ("", ";", "\n") or items[start].kws or end + 1 >= len(items):
        return False
    cap = items[end + 1]
    if cap.kws or cap.op not in (";", "\n") or len(cap.words) != 1:
        return False
    m = re.fullmatch(rf"{name}=(\$\?|\$\{{PIPESTATUS\[(\d+)\]\}})", cap.words[0])
    if not m:
        return False
    return end == i if m.group(2) is None else shell.pipestatus and int(m.group(2)) == i - start


def keeps_status(items: Sequence[Item], simple: Sequence[bool], i: int, errexit: bool) -> str | None:
    """Why the status of the top-level command `i` (errexit as it is there) is not the script's when it fails (None when it is): errexit on or a chain to the end, and no later command that is not plain."""
    later = [j for j in range(i + 1, len(items)) if items[j].words or "(" in items[j].sep or ")" in items[j].sep]
    if items[i].kws:
        return NOT_READ
    if items[i].op not in ("", ";", "\n", "&&", "&"):
        return "it follows a pipe or `||`"
    if not all(simple[j] for j in later):
        return "a later command of the script is not a plain top-level command"
    if not later:
        return None
    nsep = items[later[0]].op
    if nsep == "&&":
        return None if all(items[j].op == "&&" for j in later if items[j].words) else "a command after `&&` ... `;` replaces its exit status"
    if nsep == "||":
        after = later[1:2]
        ok = exit_literal(items[later[0]].words) and (not after or items[after[0]].op in (";", "\n"))
        return None if ok else "a `||` handler can swallow its exit status"
    if nsep == "&":
        return "it runs in the background"
    if nsep == "|":
        return "it feeds a pipe: only the last command's status counts"
    return None if errexit else "errexit is off and a later command replaces its exit status"


def bare(words: Sequence[str]) -> tuple[str, ...]:
    """The words of a compound's command with its opener (`{`, `function f {`, `x)`) cut from the front."""
    if words[:1] == ("function",) and "{" in words[:3]:
        return tuple(words[words.index("{") + 1 :])
    if words[:1] == ("{",) or (words and words[0].endswith(")") and "(" not in words[0]):
        return tuple(words[1:])
    return tuple(words)


def commands(text: str, shell: Shell = STEP_SHELL) -> list[Cmd]:
    """The commands of a shell script, leading keywords stripped, each with why its exit status is not known to reach the script's."""
    toks = tokens(text)
    items = items_of(toks)
    simple = layout(items)
    name = final_name(items) if simple is not None else None
    last = max((i for i, it in enumerate(items) if it.words), default=-1)
    why = script_problem(toks, items, simple, shell, last if name else -1)
    raised = name is not None and mentions(items, name) == 2
    out: list[Cmd] = []
    errexit = shell.errexit
    for i, it in enumerate(items):
        if it.words:
            problem = why
            if problem is None and simple is not None:
                problem = None if raised and capture_of(items, simple, shell, str(name), i) and all(simple[i:]) else keeps_status(items, simple, i, errexit)
            out.append(Cmd(it.words if problem is None else bare(it.words), problem))
        if it.words[:1] == ("set",) and why is None:
            errexit = bool(set_errexit(it.words, errexit))
    return out
