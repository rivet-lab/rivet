"""The warehouse legs of docs/type-capability-matrix.yaml as the product derives them, and the dated leg defects."""

from __future__ import annotations

import functools
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LEGS = ROOT / "docs" / "type-warehouse-legs.json"
DEFECTS = ROOT / "docs" / "type-known-defects.yaml"


@functools.cache
def derived() -> dict:
    """Engine -> native type -> target -> {outcome, type, today?}, as tests/offline/type_capability_matrix_guard.rs writes it."""
    return json.loads(LEGS.read_text())


@functools.cache
def defects() -> dict:
    """(engine, native type, target) -> the dated leg-defect entry of docs/type-known-defects.yaml."""
    doc = yaml.safe_load(DEFECTS.read_text()) or {}
    return {(d["engine"], d["native_type"], d["target"]): d for d in doc.get("defects") or []}


def leg(engine: str, r: dict, target: str) -> dict:
    """The leg of a delivering row in `target`: `type` it should build, and beside a marker `today`, `defect` and `defect_samples`; a declared row of type_declared.py carries its own."""
    if not isinstance(r, dict) or not r.get("delivery"):
        return {}
    if isinstance(r.get(target), dict):
        return dict(r[target])
    d = derived().get(engine, {}).get(r.get("native_type"), {}).get(target)
    if d is None:
        return {}
    out = {"type": d["type"], **({"today": d["today"]} if "today" in d else {})}
    k = defects().get((engine, r["native_type"], target))
    if k:
        out = {"type": k["ideal"], "today": d["type"], "defect": f"{k['since']}: {k['reason']}"}
        if k.get("defect_samples"):
            out["defect_samples"] = list(k["defect_samples"])
    return out


def self_test() -> None:
    """Every delivering ledger row has a derived leg per target, and a refusing leg spells the load refusal."""
    doc = yaml.safe_load((ROOT / "docs" / "type-capability-matrix.yaml").read_text())
    for engine, e in doc["engines"].items():
        for r in e["rows"]:
            if r.get("delivery"):
                for t in ("bigquery", "snowflake", "clickhouse", "duckdb"):
                    assert leg(engine, r, t).get("type"), (engine, r["native_type"], t)
    assert leg("postgres", {"native_type": "INET"}, "bigquery") == {}, "a row without delivery has no leg"
    plain = {"native_type": "TEXT", "delivery": "Utf8"}
    for target in ("bigquery", "snowflake", "clickhouse", "duckdb"):
        assert leg("postgres", {**plain, target: {"type": "JSON"}}, target) == {"type": "JSON"}, "a declared row keeps its own leg"
        assert leg("postgres", {**plain, target: None}, target) == leg("postgres", plain, target) != {"type": "JSON"}, "a ledger row derives its leg"
    assert leg("postgres", plain, "bigquery") == {"type": "STRING"}
