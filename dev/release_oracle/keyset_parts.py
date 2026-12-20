"""Keyset part-name marks of src/pipeline/keyset.rs, checked against the product by tests/offline/oracle_keyset_part_names.rs."""

from __future__ import annotations

import re
from typing import Iterable

__all__ = ["PARALLEL_PART_MARK", "SEQUENTIAL_PART_MARK", "parallel_ranges", "sequential_pages"]

PARALLEL_PART_MARK = "_pk_w"
SEQUENTIAL_PART_MARK = "_keyset_"

_PARALLEL = re.compile(re.escape(PARALLEL_PART_MARK) + r"(\d+)_\d+(?:_p\d+)?\.")
_SEQUENTIAL = re.compile(re.escape(SEQUENTIAL_PART_MARK) + r"([^/'.]+)\.")


def parallel_ranges(names: Iterable[str]) -> set[str]:
    """The distinct ranges the parallel keyset part names in `names` were written for."""
    return {m for n in names for m in _PARALLEL.findall(n)}


def sequential_pages(names: Iterable[str]) -> set[str]:
    """The distinct seek tags the sequential keyset part names in `names` carry."""
    return {m for n in names for m in _SEQUENTIAL.findall(n)}


if __name__ == "__main__":
    import sys

    print(PARALLEL_PART_MARK, SEQUENTIAL_PART_MARK, len(parallel_ranges(sys.argv[1:])), len(sequential_pages(sys.argv[1:])))
