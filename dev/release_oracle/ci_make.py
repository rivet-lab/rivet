"""The Makefile as the recipe lines a CI step runs through `make TARGET`: variables, `define` macros, rules, and the make functions a recipe uses."""

from __future__ import annotations

import re
from pathlib import Path

from .core import ROOT

MAX_DEPTH = 8
MAKE_RULE = re.compile(r"^([A-Za-z0-9_.%/\-]+(?:\s+[A-Za-z0-9_.%/\-]+)*)\s*:(?!=)\s*([^#]*)")
MAKE_VAR = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*(?:[:?+]?=)\s*(.*)$")
MAKE_DEFINE = re.compile(r"^define\s+(\w+)\s*$")
FUNCTION = re.compile(r"^(call|shell|if|or|and|eval|strip)\s+(.*)$", re.S)
Rules = dict[str, tuple[list[str], list[str]]]


def makefile(root: Path = ROOT) -> tuple[dict[str, str], Rules]:
    """(variables incl. `define` macros, target -> (prerequisites, recipe lines)) of the Makefile; a recipe's `\\` continuations are joined."""
    text = (root / "Makefile").read_text().replace("\\\n", " ")
    variables: dict[str, str] = {}
    rules: Rules = {}
    current: list[str] = []
    macro: tuple[str, list[str]] | None = None
    for line in text.splitlines():
        if macro:
            if line.strip() == "endef":
                variables[macro[0]] = "\n".join(macro[1])
                macro = None
            else:
                macro[1].append(line.strip())
            continue
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if line.startswith("\t"):
            for t in current:
                rules[t][1].append(line.strip())
            continue
        current = []
        define = MAKE_DEFINE.match(line)
        var = MAKE_VAR.match(line)
        rule = MAKE_RULE.match(line)
        if define:
            macro = (define.group(1), [])
        elif var and not line.startswith("."):
            variables[var.group(1)] = var.group(2).strip()
        elif rule and not rule.group(1).startswith("."):
            current = rule.group(1).split()
            for t in current:
                rules.setdefault(t, ([], []))[0].extend(rule.group(2).split())
    return variables, rules


def split_args(text: str) -> list[str]:
    """`text` cut at its top-level commas, parentheses and braces kept whole."""
    out, depth, cur = [], 0, []
    for c in text:
        depth += c in "({"
        depth -= c in ")}"
        if c == "," and depth == 0:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(c)
    return out + ["".join(cur)]


def reference_end(text: str, i: int) -> int:
    """The index just past the `$(...)` or `${...}` that starts at `text[i]`; ValueError when it never closes."""
    open_ = text[i + 1]
    close = ")" if open_ == "(" else "}"
    depth = 0
    for j in range(i + 1, len(text)):
        depth += text[j] == open_
        depth -= text[j] == close
        if depth == 0:
            return j + 1
    raise ValueError(f"unclosed make reference in `{text[:60]}`")


def function_value(name: str, args: list[str], variables: dict[str, str], depth: int, extra: list[str]) -> str:
    """The text one make function stands for: `call` the macro with its arguments, `shell` a shell substitution, `if`/`or`/`and` their first live branch (the other branches go to `extra` to be read as shell), `eval` and `strip` their text."""
    expand = [make_expand(a.strip(), variables, depth + 1, extra) for a in args]
    if name == "call":
        macro = variables.get(expand[0], "")
        body = macro
        for k, a in enumerate(expand[1:], 1):
            body = body.replace(f"$({k})", a).replace(f"${{{k}}}", a)
        return make_expand(body, variables, depth + 1, extra)
    if name == "shell":
        return "$(" + ",".join(expand) + ")"
    if name == "if":
        extra.extend([expand[0], *expand[2:]])
        return expand[1] if len(expand) > 1 else ""
    if name == "eval":
        extra.append(expand[0])
        return ""
    extra.extend(expand[1:])
    return expand[0]


def make_expand(line: str, variables: dict[str, str], depth: int = 0, extra: list[str] | None = None) -> str:
    """A recipe line with each `$(NAME)`, `${NAME}`, `$(call M,...)`, `$(shell ...)`, `$(if ...)` replaced by what make would put there (an unknown name becomes a shell `$NAME`) and `$$` by `$`; text a function drops goes to `extra`."""
    extra = extra if extra is not None else []
    out, i = [], 0
    while i < len(line):
        if line.startswith("$$", i):
            out.append("$")
            i += 2
        elif line[i] == "$" and i + 1 < len(line) and line[i + 1] in "({":
            end = reference_end(line, i)
            out.append(reference_value(line[i + 2:end - 1], variables, depth, extra))
            i = end
        else:
            out.append(line[i])
            i += 1
    return "".join(out)


def reference_value(inner: str, variables: dict[str, str], depth: int, extra: list[str]) -> str:
    """The value of the inside of one make reference: a function call, a variable, or the shell `$NAME` of an unknown one."""
    fn = FUNCTION.match(inner)
    if fn and depth < MAX_DEPTH:
        return function_value(fn.group(1), split_args(fn.group(2)), variables, depth, extra)
    if inner == "MAKE":
        return "make"
    if re.fullmatch(r"\w+|\d", inner) and inner in variables and depth < MAX_DEPTH:
        return make_expand(variables[inner], variables, depth + 1, extra)
    return f"${inner}" if re.fullmatch(r"\w+", inner) else f"$({inner})"
