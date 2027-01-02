"""The cloud env every live warehouse cell reads, filled from dev/stand/registry.yaml.

    python -m dev.pytools.warehouse_env -- CMD ...   fill the env, say which, then exec CMD
    python -m dev.pytools.warehouse_env --self-test  check which runs wake which warehouse

A cloud warehouse bills real money and runs only in the release gate: outside it, no changed path wakes one, only RIVET_WAREHOUSE_LIVE=bigquery|snowflake|all does (none leaves both out).
A variable the shell already set wins. BigQuery/GCS are filled when a Google credential is at
hand, Snowflake when the `snow` connection logs in and sees the schema; otherwise the line says
SKIP and the cells report that nothing was verified. The release gate fills both here; every other run uses the local oracles unless it names a warehouse.
"""

from __future__ import annotations

import abc
import json
import os
import re
import sys
from pathlib import Path
from unittest import mock

if __package__:
    from . import registry, shell
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import registry  # type: ignore[no-redef]
    import shell  # type: ignore[no-redef]

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import SomeEngines  # noqa: E402


def bigquery() -> str:
    """Fill the BigQuery/GCS env where empty when a Google credential is at hand; the line saying which."""
    if not shell.run(["gcloud", "auth", "print-access-token"], timeout=120).ok:
        return ("BigQuery/GCS legs SKIP: no Google credential (`gcloud auth print-access-token` failed: "
                "`gcloud auth login` and `gcloud auth application-default login`)")
    project, bucket, location = registry.warehouse()
    for var, value in (("BQ_ORACLE_PROJECT", project), ("BQ_ORACLE_BUCKET", bucket),
                       ("BQ_ORACLE_DATASET", registry.bq_tmp("gate"))):
        os.environ[var] = os.environ.get(var) or value
    for var, value in (("BIGQUERY_TEST_PROJECT", os.environ["BQ_ORACLE_PROJECT"]),
                       ("RIVET_TEST_GCS_BUCKET", os.environ["BQ_ORACLE_BUCKET"]), ("BIGQUERY_TEST_LOCATION", location)):
        os.environ[var] = os.environ.get(var) or value
    return f"warehouse: BigQuery {os.environ['BQ_ORACLE_PROJECT']} ({location}), GCS bucket {os.environ['BQ_ORACLE_BUCKET']}"


def _snow_login(conn: str) -> dict:
    """The key-pair parameters of one `snow` connection (rivet signs in with the same account, user and key)."""
    listing = shell.run(["snow", "connection", "list", "--format", "json"], timeout=120)
    try:
        rows = json.loads((listing.stdout or "")[(listing.stdout or "").index("["):])
    except ValueError:
        return {}
    return next((r.get("parameters") or {} for r in rows if r.get("connection_name") == conn), {})


def snowflake() -> str:
    """Fill the Snowflake env where empty when the `snow` connection logs in and sees the schema (rivet's own login comes from that connection's account, user and key); the line saying which."""
    sf = registry.snowflake()
    conn = os.environ.get("RIVET_SF_CONNECTION") or sf["connection"]
    database = os.environ.get("RIVET_SF_DATABASE") or sf["database"]
    schema = os.environ.get("RIVET_SF_SCHEMA") or sf["schema"]
    probe = shell.run(["snow", "sql", "-c", conn, "--format", "json", "-q",
                       f"SHOW SCHEMAS LIKE '{schema}' IN DATABASE {database}"], timeout=120)
    if not probe.ok:
        why = " ".join(re.sub("[─-╿]", " ", probe.stderr or probe.stdout or "").split())[:200]
        return (f"Snowflake legs SKIP: the `snow` connection `{conn}` did not log in "
                f"(`snow connection test -c {conn}`): {why}")
    try:
        found = json.loads(probe.stdout or "[]")
    except json.JSONDecodeError:
        found = []
    if not found:
        return f"Snowflake legs SKIP: no schema {database}.{schema} for the `snow` connection `{conn}`"
    login = _snow_login(conn)
    for var, value in (("RIVET_SNOWFLAKE_ACCOUNT", login.get("account")), ("RIVET_SNOWFLAKE_USER", login.get("user")),
                       ("RIVET_SNOWFLAKE_KEY", os.path.expanduser(login.get("private_key_file") or "") or None),
                       ("RIVET_SNOWFLAKE_ROLE", login.get("role"))):
        if value:
            os.environ[var] = os.environ.get(var) or value
    missing = [v for v in ("RIVET_SNOWFLAKE_ACCOUNT", "RIVET_SNOWFLAKE_USER", "RIVET_SNOWFLAKE_KEY") if not os.environ.get(v)]
    if missing:
        return (f"Snowflake legs SKIP: the `snow` connection `{conn}` carries no key-pair login for rivet "
                f"(set {', '.join(missing)}, or add account, user and private_key_file to the connection)")
    for var, value in (("RIVET_SF_CONNECTION", conn), ("RIVET_SF_WAREHOUSE", sf["warehouse"]),
                       ("RIVET_SF_DATABASE", database), ("RIVET_SF_SCHEMA", schema),
                       ("RIVET_SF_STORAGE_INTEGRATION", sf["storage_integration"]),
                       ("SNOWFLAKE_TEST_CONNECTION", conn), ("SNOWFLAKE_TEST_DATABASE", database),
                       ("SNOWFLAKE_TEST_SCHEMA", schema), ("RIVET_SF_TEST_WAREHOUSE", sf["warehouse"]),
                       ("RIVET_SF_TEST_DATABASE", database), ("RIVET_SF_TEST_SCHEMA", schema)):
        os.environ[var] = os.environ.get(var) or value
    return (f"warehouse: Snowflake {os.environ['RIVET_SF_DATABASE']}.{os.environ['RIVET_SF_SCHEMA']} "
            f"(connection {os.environ['RIVET_SF_CONNECTION']}, warehouse {os.environ['RIVET_SF_WAREHOUSE']})")


class CloudEnv(SomeEngines):
    """A warehouse that bills real money: how a run's env for it is filled."""

    @abc.abstractmethod
    def fill(self) -> str:
        """Fill the env where empty; the line saying which."""


class BigQueryEnv(CloudEnv):
    """BigQuery and its GCS bucket."""

    engine = "bigquery"
    fill = staticmethod(bigquery)


class SnowflakeEnv(CloudEnv):
    """Snowflake."""

    engine = "snowflake"
    fill = staticmethod(snowflake)


WAREHOUSES = CloudEnv.keys()


def wanted(kind: str, switch: str, gate: bool = False) -> str | None:
    """None when this warehouse runs; else the SKIP reason naming how to run it."""
    if gate:
        return None
    named = {w.strip() for w in switch.lower().split(",") if w.strip()}
    if kind in named or "all" in named:
        return None
    if "none" in named:
        return f"RIVET_WAREHOUSE_LIVE={switch} leaves {kind} out"
    if named:
        return f"RIVET_WAREHOUSE_LIVE={switch} does not name {kind}"
    return f"runs only in the release gate, set RIVET_WAREHOUSE_LIVE={kind} to force"


def fill(kind: str, gate: bool = False) -> str:
    """Fill one warehouse's env when this run wants it; the line saying which."""
    why = wanted(kind, os.environ.get("RIVET_WAREHOUSE_LIVE", ""), gate)
    if why:
        return f"{kind} legs SKIP: {why}"
    return CloudEnv.of(kind).fill()


def env_lines(gate: bool) -> list[str]:
    """Fill both warehouses' env as this run calls for (a release gate fills both); the lines saying which."""
    return [fill(kind, gate) for kind in WAREHOUSES]


def self_test() -> int:
    """Check the gate rule and the switch on fixed inputs, and that a gate fills both."""
    bad = []
    only = "runs only in the release gate, set RIVET_WAREHOUSE_LIVE="
    switches = []
    for kind, other in (("bigquery", "snowflake"), ("snowflake", "bigquery")):
        switches += [
            (kind, "", False, only + kind), (kind, kind, False, None), (kind, kind.upper(), False, None), (kind, "all", False, None),
            (kind, "bigquery,snowflake", False, None), (kind, other, False, "does not name"), (kind, "none", False, "leaves"),
            (kind, "", True, None), (kind, "none", True, None), (kind, other, True, None),
        ]
    for kind, switch, gate, want in switches:
        got = wanted(kind, switch, gate)
        if (want is None) != (got is None) or (want and want not in got):
            bad.append((kind, switch, gate))
    prior = os.environ.pop("RIVET_WAREHOUSE_LIVE", None)
    marks = ["first", "second"]
    fakes = [mock.patch.object(CloudEnv.of(kind), "fill", lambda mark=mark: mark) for kind, mark in zip(WAREHOUSES, marks, strict=True)]
    for fake in fakes:
        fake.start()
    try:
        for kind in WAREHOUSES:
            want = f"{kind} legs SKIP: runs only in the release gate, set RIVET_WAREHOUSE_LIVE={kind} to force"
            if fill(kind) != want:
                bad.append(("skip line", fill(kind)))
        os.environ["RIVET_WAREHOUSE_LIVE"] = "none"
        if env_lines(gate=True) != marks:
            bad.append(("the gate fills both", env_lines(gate=True)))
        os.environ.pop("RIVET_WAREHOUSE_LIVE")
        if any(not line.endswith("to force") for line in env_lines(gate=False)):
            bad.append(("outside the gate both stay out", env_lines(gate=False)))
        for name, want in ((WAREHOUSES[0], [marks[0], None]), (WAREHOUSES[1], [None, marks[1]]), ("all", marks)):
            os.environ["RIVET_WAREHOUSE_LIVE"] = name
            got = env_lines(gate=False)
            if any(w is None and "legs SKIP" not in g or w is not None and g != w for g, w in zip(got, want)):
                bad.append((f"RIVET_WAREHOUSE_LIVE={name}", got))
    finally:
        for fake in fakes:
            fake.stop()
        os.environ.pop("RIVET_WAREHOUSE_LIVE", None)
        if prior is not None:
            os.environ["RIVET_WAREHOUSE_LIVE"] = prior
    if bad:
        print(f"warehouse_env self-test FAILED: {bad}", file=sys.stderr)
        return 1
    print("warehouse_env self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Fill the env this run names, print both lines, exec the command after `--`."""
    if argv == ["--self-test"]:
        return self_test()
    cmd = argv[1:] if argv[:1] == ["--"] else argv
    if not cmd:
        print(__doc__, file=sys.stderr)
        return 2
    for line in env_lines(gate=False):
        print(f"  {line}", file=sys.stderr, flush=True)
    os.execvp(cmd[0], cmd)


if __name__ == "__main__":
    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
