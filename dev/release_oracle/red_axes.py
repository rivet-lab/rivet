"""The typed axes a ledger key is read against: the product's codes (`codes::ALL`) and the leftover kinds of a failed run (`Leftover::ALL`) from the view `tests/offline/known_red_guard.rs` emits and holds equal (dev/release_oracle/red_axes.json), and the source engines from `SourceType::key_name` through `dev/pytools/engine_keys.py`."""

from __future__ import annotations

import json
import re
from enum import Enum
from pathlib import Path

from dev.pytools.engine_keys import source_keys

VIEW = Path(__file__).with_name("red_axes.json")
_AXES = json.loads(VIEW.read_text(encoding="utf-8"))
_TOKEN = re.compile(r"(?<![A-Za-z0-9_])RIVET_[A-Z0-9_]*[A-Z0-9](?![A-Za-z0-9_])")

Code = Enum("Code", {c: c for c in _AXES["codes"]})
Code.__doc__ = "A product error code: every member of `codes::ALL`, by its id."
SourceEngine = Enum("SourceEngine", {e.upper(): e for e in source_keys()})
SourceEngine.__doc__ = "A source engine: every `SourceType::ALL` member, by its key name."
Leftover = Enum("Leftover", {s.replace("-", "_").upper(): s for s in _AXES["leftovers"]})
Leftover.__doc__ = "What a failed run may leave: every `Leftover::ALL` member, by its slug."


def codes_in(text: str) -> frozenset[Code | str]:
    """Every `RIVET_*` token of `text`: a `Code` when the product declares it, else the token itself."""
    known = {c.value: c for c in Code}
    return frozenset(known.get(t, t) for t in _TOKEN.findall(text))


def self_test() -> int:
    """The view reads back: a declared code is a `Code`, an env name is kept as text, and every axis is non-empty."""
    assert len(Code) > 100 and len(SourceEngine) >= 5 and len(Leftover) > 10, (len(Code), len(SourceEngine), len(Leftover))
    some = next(iter(Code))
    assert codes_in(f"refused[{some.value} exit 1] (RIVET_LOSS_RATIO=4)") == {some, "RIVET_LOSS_RATIO"}
    assert codes_in(f"X{some.value} {some.value}_MORE") == frozenset({f"{some.value}_MORE"}), "a code inside a longer word is not that code"
    print(f"red_axes self-test: ok ({len(Code)} codes, {len(SourceEngine)} engines, {len(Leftover)} leftover kinds)")
    return 0


if __name__ == "__main__":
    raise SystemExit(self_test())
