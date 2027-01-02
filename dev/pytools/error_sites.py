"""The early-exit sites of product Rust, read by `dev/pytools/seams.py`.

A site is a `bail!` (any `*bail!`), `ensure!`, `anyhow!`, `CodedError::new` or
`return Err` in product code.

    python3 dev/pytools/error_sites.py --self-test
"""

from __future__ import annotations

import re
import sys

SCRUB = re.compile(
    r"//[^\n]*|/\*.*?\*/"
    r'|b?r(#*)".*?"\1|b?"(?:\\.|[^"\\])*"'
    r"|b?'(?:\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.)|[^'\\\n])'",
    re.S,
)
SITE = re.compile(r"\b(\w*bail|ensure|anyhow)!\s*\(|\b(CodedError::new)\(|\b(return\s+Err)\(")
TEST_MOD = re.compile(r"#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{")


def blank(src: str) -> str:
    """The source with comments and literals replaced by spaces, every offset kept."""
    return SCRUB.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), src)


def product(src: str) -> str:
    """`blank(src)` with every `#[cfg(test)] mod … { … }` blanked too."""
    text = blank(src)
    while m := TEST_MOD.search(text):
        depth, end = 0, len(text)
        for j in range(m.end() - 1, len(text)):
            depth += (text[j] == "{") - (text[j] == "}")
            if depth == 0:
                end = j + 1
                break
        text = text[: m.start()] + re.sub(r"[^\n]", " ", text[m.start() : end]) + text[end:]
    return text


def sites(src: str) -> list[tuple[int, int, str]]:
    """(line, byte column, kind) of the first early exit on each product line; both 1-based."""
    out = []
    for n, (line, raw) in enumerate(zip(product(src).split("\n"), src.split("\n")), 1):
        if m := SITE.search(line):
            kind = m.group(1) + "!" if m.group(1) else re.sub(r"\s+", " ", m.group(2) or m.group(3))
            out.append((n, len(raw[: m.start()].encode()) + 1, kind))
    return out


def is_test_file(path: str) -> bool:
    """A file that is test code as a whole."""
    return "/tests/" in path or path.endswith(("/tests.rs", "_tests.rs"))


def self_test() -> int:
    """A tiny file: each site lands where a reader would put it, and comments, strings and test modules hold none."""
    src = (
        "fn f(x: u8) -> Result<u8> {\n"                                    # 1
        "    if x == 0 {\n"                                                # 2
        "        bail!(\"zero\");\n"                                       # 3
        "    }\n"                                                          # 4
        "    let y = g(x).ok_or_else(|| anyhow!(\"none\"))?;\n"            # 5
        "    if x == 9 { return Err(CodedError::new(E, \"nine\").into()); }\n"  # 6
        "    // bail!(\"in a comment\")\n"                                 # 7
        "    let s = \"ensure!(in a string)\";\n"                          # 8
        "    rivet_bail!(E, \"always\");\n"                                # 9
        "}\n"                                                              # 10
        "const C: X = X { e: || anyhow!(\"const\") };\n"                   # 11
        "#[cfg(test)]\n"
        "mod tests {\n"
        "    fn t() { bail!(\"test code\"); }\n"
        "}\n"
        "fn after() { ensure!(ok, \"after the test module\"); }\n"         # 16
    )
    got = sites(src)
    assert [(n, k) for n, _, k in got] == [(3, "bail!"), (5, "anyhow!"), (6, "return Err"), (9, "rivet_bail!"), (11, "anyhow!"), (16, "ensure!")], got
    assert got[1][1] == 32 and got[0][1] == 9, got
    assert is_test_file("src/x/tests/t.rs") and is_test_file("src/x_tests.rs") and not is_test_file("src/a.rs")
    print("error_sites self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """`--self-test`, or the usage."""
    if argv[1:] == ["--self-test"]:
        return self_test()
    print(__doc__)
    return 2


if __name__ == "__main__":
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv))
