#!/usr/bin/env python3
"""The seam for what a script asks of a source engine: a family class declares the questions, one subclass per engine answers them, and no caller compares an engine's name.

    per_engine.py --self-test
"""

from __future__ import annotations

import abc
import functools
import sys
from pathlib import Path
from typing import ClassVar, Self

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools import shell  # noqa: E402
from dev.pytools.engine_keys import source_keys  # noqa: E402


class PerEngine(abc.ABC):
    """The base of every family; a class that names its `engine` answers for that engine, and a question with no answer is abstract."""

    engine: ClassVar[str]

    @classmethod
    def keys(cls) -> tuple[str, ...]:
        """The names a family must answer for: the product's source engines."""
        return source_keys()

    @classmethod
    def _answers(cls) -> list[type[Self]]:
        """Every class below `cls` that names an engine of its own."""
        found = []
        for sub in cls.__subclasses__():
            found += [sub] if "engine" in vars(sub) else []
            found += sub._answers()
        return found

    @classmethod
    @functools.cache
    def every(cls) -> dict[str, Self]:
        """Each engine's answers in the product's order; an engine without a class, one with two, a class for no engine and an abstract question are errors."""
        named = [c.engine for c in cls._answers()]
        if sorted(named) != sorted(cls.keys()):
            raise TypeError(f"{cls.__name__} answers for {sorted(named)}, the product has {sorted(cls.keys())}")
        made = {c.engine: c() for c in cls._answers()}
        return {key: made[key] for key in cls.keys()}

    @classmethod
    def of(cls, engine: str) -> Self:
        """The answers for `engine`, by its key name."""
        try:
            return cls.every()[engine]
        except KeyError:
            raise ValueError(f"`{engine}` is none of {', '.join(cls.keys())}") from None


class SomeEngines(PerEngine):
    """The base of a family for a tool that serves some engines only: it answers for the classes it has, and `of` refuses any other engine."""

    @classmethod
    def keys(cls) -> tuple[str, ...]:
        """The engines the family has a class for."""
        return tuple(c.engine for c in cls._answers())


def self_test() -> int:
    """A full family answers in product order; a missing engine, a second class, a stray one and an unanswered question are refused."""
    names = source_keys()

    def family(engines: tuple[str, ...], answer: bool = True) -> type[PerEngine]:
        """A family with one class per name of `engines`, half of them through a shared base."""

        class Family(PerEngine):
            """One question."""

            @abc.abstractmethod
            def asks(self) -> str:
                """The question."""

        class Shared(Family):
            """A base that names no engine."""

        for i, e in enumerate(engines):
            type(e, (Shared if i % 2 else Family,), {"engine": e, **({"asks": lambda self: self.engine} if answer else {})})
        return Family

    full = family(names)
    assert list(full.every()) == list(names) and [full.of(e).asks() for e in names] == list(names)
    for why, broken in (("a missing engine", family(names[1:])), ("two classes", family((*names, names[0]))), ("a stray class", family((*names, "db9"))), ("an unanswered question", family(names, False))):
        try:
            broken.every()
        except TypeError:
            continue
        raise AssertionError(f"{why} was accepted")
    try:
        full.of("db9")
    except ValueError as e:
        assert "db9" in str(e)
    else:
        raise AssertionError("an unknown engine got an answer")
    some = type("Some", (SomeEngines,), {})
    kept = type("Kept", (some,), {"engine": names[0]})
    assert list(some.every()) == [names[0]] and type(some.of(names[0])) is kept
    try:
        some.of(names[1])
    except ValueError as e:
        assert names[1] in str(e)
    else:
        raise AssertionError("an engine the tool does not serve got an answer")
    print("per_engine self-test: ok")
    return 0


if __name__ == "__main__":
    shell.usage(__doc__)
    raise SystemExit(self_test())
