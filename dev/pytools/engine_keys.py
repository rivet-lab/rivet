"""The source engines as the product names them: the `SourceType::key_name` table of crates/rivet-core/src/engine.rs, the one reader the dev tools share."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENGINE_TABLE = "crates/rivet-core/src/engine.rs"
KEY_ARM = re.compile(r'SourceType::(\w+) => "(\w+)"')


def source_keys(root: Path = ROOT) -> tuple[str, ...]:
    """The key name of every `SourceType`, in `key_name` arm order; a missing or empty table is an error."""
    text = (root / ENGINE_TABLE).read_text()
    start = text.find("fn key_name")
    if start < 0:
        raise ValueError(f"{ENGINE_TABLE} has no `fn key_name`")
    end = text.find("\n    }\n", start)
    if end < 0:
        raise ValueError(f"{ENGINE_TABLE} has no end to `fn key_name`")
    names = tuple(key for _, key in KEY_ARM.findall(text[start:end]))
    if not names:
        raise ValueError(f"{ENGINE_TABLE} has no `SourceType::X => \"name\"` arm in key_name")
    return names
