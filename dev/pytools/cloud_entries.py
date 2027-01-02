"""The registry of every file that can start a cloud warehouse or bucket run, checked against the repo by `--self-test`.

    python -m dev.pytools.cloud_entries --self-test   fail on an unregistered or stale entry, a registry fallback, an ungated Makefile entry

Verdicts: seam (decides or fills the cloud env), gate (a release-gate stage that reads only the env the gate fills),
switch (reachable outside the gate only through RIVET_WAREHOUSE_LIVE), inert (names a marker, starts nothing).
"""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from unittest import mock

if __package__:
    from . import cloud_exports, shell, warehouse_env
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import cloud_exports  # type: ignore[no-redef]
    import shell  # type: ignore[no-redef]
    import warehouse_env  # type: ignore[no-redef]

ROOT = shell.ROOT
SELF = "dev/pytools/cloud_entries.py"
MARKERS = re.compile(
    r"BQ_ORACLE_|BIGQUERY_TEST_|RIVET_TEST_GCS_BUCKET|RIVET_TEST_BQ_|SNOWFLAKE_TEST_|RIVET_SF_|RIVET_SNOWFLAKE_|RIVET_WAREHOUSE_LIVE"
    r"|warehouse_env|registry\.(?:warehouse|snowflake)\(|warehouse_or_skip|staging_bucket_or_skip|gcloud storage|gsutil|sweep-test-cloud|property-cloud-legs"
)
FALLBACK = re.compile(r"registry\.(?:warehouse|snowflake)\(|registry::(?:warehouse|staging_bucket)\(|get-value project")
SCANNED = (".py", ".rs", ".yml", ".yaml")

ENTRIES: dict[str, str] = {
    "Makefile": "switch: test-live, test-types-bigquery/-snowflake, property-no-silent-null-load-cloud, property-cloud-legs and sweep-test-cloud run through warehouse_env or the sweep switch; the gate targets sweep with --gate",
    ".github/workflows/nightly-live.yml": "inert: names the cloud vars the census expects missing; no step fills them or runs a cloud cell",
    "dev/pytools/cloud_exports.py": "switch: the real-GCS export refuses unless RIVET_WAREHOUSE_LIVE names bigquery; MinIO and fake-gcs stay local",
    "dev/pytools/devbox_load.py": "inert: its phase 6 runs make sweep-test-db sweep-test-cloud, which the switch gates",
    "dev/pytools/fix.py": "inert: permission list for agents, no run",
    "dev/pytools/nextest_groups.py": "inert: placeholder values and a placeholder token, so a warehouse cell lists its needs and ends before it dials",
    "dev/pytools/render_gifs.py": "switch: the real-GCS scenario needs GCS_DEMO_BUCKET or RIVET_TEST_GCS_BUCKET, no registry bucket",
    "dev/pytools/same_name.py": "switch: the BigQuery leg needs BQ_ORACLE_PROJECT and BQ_ORACLE_BUCKET, else a printed SKIP",
    "dev/pytools/satellite.py": "gate: a gate satellite fills the cloud env through warehouse_env with RIVET_WAREHOUSE_LIVE named on its cell",
    "dev/pytools/scenario_artifacts.py": "switch: the warehouse scenarios need RIVET_SCEN_* or BIGQUERY_TEST_PROJECT and a bucket, else a named skip",
    "dev/pytools/sweep.py": "switch: the cloud sweep runs under the gate flag or RIVET_WAREHOUSE_LIVE naming bigquery",
    "dev/pytools/warehouse_env.py": "seam: the one place that decides which run fills the cloud env",
    "dev/release-oracle/lib/gcs_pull.py": "gate: pulls objects a gate cell wrote, from the bucket the env names",
    "dev/release-oracle/matrix.yaml": "inert: the gate's stage table naming the env its cloud stage reads",
    "dev/release_oracle/__main__.py": "gate: fills the cloud env only for the full and island gates, else through the switch",
    "dev/release_oracle/bigquery.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/blessed_flow.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/blessed_path.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/cloud_legs.py": "gate: the cloud tier reads the env warehouse_env fills",
    "dev/release_oracle/cloud_record.py": "gate: reads the cloud env a gate cell recorded",
    "dev/release_oracle/concurrency.py": "gate: its GCS leg needs a bucket from the env",
    "dev/release_oracle/core.py": "gate: names the cloud env of a cell",
    "dev/release_oracle/duck.py": "gate: the DuckDB oracle needs BQ_ORACLE_PROJECT to read BigQuery",
    "dev/release_oracle/field_state.py": "gate: needs BQ_ORACLE_PROJECT and BQ_ORACLE_BUCKET",
    "dev/release_oracle/gcp.py": "gate: gcloud/bq helpers called with the env's project and bucket",
    "dev/release_oracle/partner_shape.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/perf.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/property_no_silent_null_load.py": "switch: the cloud targets run only when --targets names them, which the Makefile does through warehouse_env",
    "dev/release_oracle/rig_oracle.py": "gate: reads the cloud env of the rig cells",
    "dev/release_oracle/shared_state.py": "gate: needs BQ_ORACLE_PROJECT",
    "dev/release_oracle/skip_census.py": "inert: grades skip reasons that name a missing cloud var",
    "dev/release_oracle/upgrade.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/upgrade_cdc_load.py": "gate: reads BQ_ORACLE_* only",
    "dev/release_oracle/upgrade_matrix.py": "gate: reads BQ_ORACLE_* only, a named skip without them",
    "dev/seeded/recall.py": "inert: a fixture string in a self-test",
    "tests/common/bigquery.rs": "seam: the BigQuery live-cell seam, names a warehouse only from BIGQUERY_TEST_PROJECT and RIVET_TEST_GCS_BUCKET",
    "tests/common/registry.rs": "seam: reads the registry text; the warehouse is named by env alone",
    "tests/common/snowflake.rs": "seam: the Snowflake live-cell seam, switched by RIVET_SF_CONNECTION",
    "tests/harness/mod.rs": "switch: matrix cells skip without RIVET_TEST_GCS_BUCKET",
    "tests/live/live_cdc_backfill.rs": "switch: skips without the warehouse env",
    "tests/live/live_cdc_full_cycle.rs": "switch: skips without the warehouse env",
    "tests/live/live_cdc_multi_table_cycle.rs": "switch: skips without the warehouse env",
    "tests/live/live_clickhouse_load.rs": "switch: the GCS pull cell skips without the warehouse env",
    "tests/live/live_partition_cloud.rs": "switch: the real-GCS partition cell skips without the warehouse env",
    "tests/live/live_shared_state_same_name.rs": "switch: skips without the warehouse env",
    "tests/offline/harness_env_hygiene_guard.rs": "inert: a guard over env reads",
    "tests/offline/skip_is_not_a_pass_guard.rs": "inert: a guard over skip wording",
    "tests/type_roundtrip/bigquery_load.rs": "switch: the cloud validator skips without the warehouse env",
    "tests/type_roundtrip/snowflake_load.rs": "switch: the cloud validator skips without RIVET_SF_CONNECTION",
}
VERDICTS = ("seam", "gate", "switch", "inert")
MAKE_ENTRY = re.compile(
    r"type_roundtrip (?:bigquery|snowflake)_validates|cargo nextest run --run-ignored all|cloud_legs --tier cloud|property_no_silent_null_load --targets|sweep test-cruft --cloud"
)


def scan(root: Path = ROOT) -> set[str]:
    """Every scanned file that carries a cloud marker, with the Makefile, .github, dev and tests trees walked."""
    found: set[str] = set()
    for top in ("Makefile", ".github", "dev", "tests"):
        base = root / top
        for path in [base] if base.is_file() else sorted(base.rglob("*")) if base.exists() else []:
            rel = path.relative_to(root).as_posix()
            if "__pycache__" in rel or rel == SELF or not (path.name == "Makefile" or path.suffix in SCANNED) or not path.is_file():
                continue
            if MARKERS.search(path.read_text(errors="replace")):
                found.add(rel)
    return found


def problems(root: Path = ROOT, entries: dict[str, str] | None = None) -> list[str]:
    """Unregistered files, stale rows, unknown verdicts, a registry fallback outside a seam, an ungated Makefile entry."""
    entries = ENTRIES if entries is None else entries
    found = scan(root)
    bad = [f"{p}: names a cloud marker and is not in ENTRIES" for p in sorted(found - entries.keys())]
    bad += [f"{p}: in ENTRIES but no longer names a cloud marker" for p in sorted(entries.keys() - found)]
    bad += [f"{p}: verdict `{v.split(':')[0]}` is not one of {VERDICTS}" for p, v in entries.items() if v.split(":")[0] not in VERDICTS]
    for path in sorted(found & entries.keys()):
        if entries[path].startswith("seam"):
            continue
        for n, line in enumerate((root / path).read_text(errors="replace").splitlines(), 1):
            if FALLBACK.search(line) and not line.lstrip().startswith(("#", "//", '"""')):
                bad.append(f"{path}:{n}: reads the registry or gcloud config for a warehouse outside a seam")
    for n, line in enumerate((root / "Makefile").read_text().splitlines(), 1):
        if MAKE_ENTRY.search(line) and not line.lstrip().startswith("#") and not ("warehouse_env" in line or "--gate" in line or "sweep test-cruft --cloud" in line):
            bad.append(f"Makefile:{n}: starts a cloud entry outside warehouse_env and outside the gate flag")
    return bad


def _cloud_exports_self_test() -> list[str]:
    """The real-GCS export refuses without the switch before it reads any config, and runs past the refusal with it."""
    bad = []
    with mock.patch.dict(os.environ, {"RIVET_WAREHOUSE_LIVE": ""}):
        try:
            cloud_exports.gcs("check", config="/nonexistent/rivet.yaml")
            bad.append("the real-GCS export ran without the switch")
        except shell.Fail as e:
            if "RIVET_WAREHOUSE_LIVE" not in str(e.hint) or e.code != 2:
                bad.append(f"the real-GCS export refused for another reason: {e.message}")
    with mock.patch.dict(os.environ, {"RIVET_WAREHOUSE_LIVE": "bigquery"}):
        try:
            cloud_exports.gcs("check", config="/nonexistent/rivet.yaml")
        except shell.Fail as e:
            if "config not found" not in e.message:
                bad.append(f"with the switch the export did not reach its config: {e.message}")
    return bad


def self_test() -> int:
    """Check the registry against the repo, and plant an unregistered file, a stale row and a registry fallback to see each refused."""
    import tempfile

    bad = problems() + _cloud_exports_self_test()
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        (root / "dev").mkdir()
        (root / "Makefile").write_text("t:\n\tcargo test --test type_roundtrip bigquery_validates\n")
        (root / "dev" / "new.py").write_text("p = os.environ['BQ_ORACLE_PROJECT'] or registry.warehouse()[0]\n")
        got = problems(root, {"dev/gone.py": "gate: x", "dev/new.py": "gate: x"})
        for want in ("dev/gone.py: in ENTRIES but no longer", "dev/new.py:1: reads the registry", "Makefile:2: starts a cloud entry"):
            if not any(want in g for g in got):
                bad.append(f"planted case not refused: {want}")
        if not any("is not in ENTRIES" in g for g in problems(root, {})):
            bad.append("an unregistered file was not refused")
    if bad:
        print("cloud_entries self-test FAILED:\n  " + "\n  ".join(bad), file=sys.stderr)
        return 1
    print(f"cloud_entries self-test: ok, {len(ENTRIES)} entry points ({', '.join(f'{v} {sum(e.startswith(v) for e in ENTRIES.values())}' for v in VERDICTS)})")
    return 0


if __name__ == "__main__":
    shell.usage(__doc__)
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else 2)
