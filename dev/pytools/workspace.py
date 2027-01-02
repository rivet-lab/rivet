"""The product source roots of the cargo workspace, read from its Cargo.toml members.

    python -m dev.pytools.workspace             print one product source root per line
    python -m dev.pytools.workspace --self-test
"""

from __future__ import annotations

import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HARNESS = ("tests/", "benches/", "examples/", "fuzz/", "dev/")


def members(root: Path = ROOT) -> list[str]:
    """Repo-relative workspace member dirs, member globs expanded and `exclude` dropped, `.` for the root package."""
    ws = tomllib.loads((root / "Cargo.toml").read_text()).get("workspace", {})
    skip = {Path(e).as_posix() for e in ws.get("exclude", [])}
    out: list[str] = []
    for m in ws.get("members", []):
        hits = sorted(p for p in root.glob(m) if (p / "Cargo.toml").is_file()) if any(c in m for c in "*?[") else [root / m]
        out += [rel for p in hits if (rel := p.resolve().relative_to(root.resolve()).as_posix()) not in skip and rel not in out]
    return out


def product_src(root: Path = ROOT) -> tuple[str, ...]:
    """`<member>/src/` of every member outside the harness dirs (`src/` for the root package), each with a trailing slash."""
    roots = tuple("src/" if m == "." else f"{m}/src/" for m in members(root) if not (m + "/").startswith(HARNESS))
    if not roots:
        raise SystemExit(f"workspace: no product member in {root / 'Cargo.toml'}; a scan over it would see nothing")
    return roots


def is_product(path: str, roots: tuple[str, ...]) -> bool:
    """True when a repo-relative path lies under one of the product source roots."""
    return path.startswith(roots)


def self_test() -> int:
    """Members from a fixture manifest: a glob, an exclude, the root package and a harness member."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for d in ("crates/a", "crates/b", "crates/gone", "tests/scenarios"):
            (root / d / "src").mkdir(parents=True)
            (root / d / "Cargo.toml").write_text("[package]\n")
        (root / "crates/notacrate").mkdir()
        (root / "Cargo.toml").write_text('[package]\nname = "top"\n\n[workspace]\nmembers = [".", "crates/*", "tests/scenarios"]\nexclude = ["crates/gone"]\n')
        assert members(root) == [".", "crates/a", "crates/b", "tests/scenarios"], members(root)
        assert product_src(root) == ("src/", "crates/a/src/", "crates/b/src/"), product_src(root)
        assert is_product("crates/b/src/x.rs", product_src(root)) and not is_product("tests/scenarios/src/x.rs", product_src(root))
        (root / "Cargo.toml").write_text('[workspace]\nmembers = ["tests/scenarios"]\n')
        try:
            product_src(root)
            raise AssertionError("a workspace with no product member must refuse, not scan nothing")
        except SystemExit:
            pass
    real = product_src()
    assert "src/" in real and all((ROOT / r).is_dir() for r in real), real
    assert len(real) == len([m for m in members() if not m.startswith("tests/")]), real
    print("workspace self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Print the product source roots or run the self-test."""
    if argv == ["--self-test"]:
        return self_test()
    print("\n".join(product_src()))
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
