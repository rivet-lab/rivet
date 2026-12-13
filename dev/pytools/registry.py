"""The stand registry (dev/stand/registry.yaml): every name the tests and the gate use."""

from __future__ import annotations

import functools
import json
import os
import re
import socket
from pathlib import Path

import yaml

PATH = Path(__file__).resolve().parents[1] / "stand" / "registry.yaml"


@functools.lru_cache(maxsize=1)
def load() -> dict:
    """The parsed registry."""
    return yaml.safe_load(PATH.read_text())


@functools.lru_cache(maxsize=1)
def stand_entries() -> dict[str, dict]:
    """The stand registry's generated view (dev/stand/stand.json): service -> entry."""
    return json.loads((PATH.parent / "stand.json").read_text())["entries"]


def live_services(file: str = "docker-compose.yaml") -> dict[str, str]:
    """service -> compose profile for every service of `file` a live test names (`live:` in its `x-stand` entry)."""
    return {n: e["profile"] for n, e in stand_entries().items() if e["live"] and e["file"] == file}


def source(name: str) -> dict:
    """`{container, url}` of one stand source; the running container publishing the URL's
    port stands in when compose has recreated the declared one under another index."""
    x = dict(load()["sources"][name])
    x["container"] = _running_container(x["container"], x["url"])
    return x


def _running_container(declared: str, url: str) -> str:
    """`declared` if it runs, else the running container that publishes `url`'s port."""
    import subprocess
    from urllib.parse import urlparse

    def ps(*filters: str) -> list[str]:
        try:
            out = subprocess.run(["docker", "ps", "--format", "{{.Names}}", *filters],
                                 capture_output=True, text=True, timeout=20).stdout
        except (OSError, subprocess.SubprocessError):
            return []
        return [n for n in out.split() if n]

    if declared in ps("--filter", f"name=^{declared}$"):
        return declared
    port = urlparse(url).port
    found = ps("--filter", f"publish={port}") if port else []
    return found[0] if len(found) == 1 else declared


def gate_profiles() -> dict[str, dict]:
    """Compose profile → {services, url} for every profile the release gate starts itself."""
    return dict(load()["gate_profiles"])


def warehouse() -> tuple[str, str, str]:
    """(BigQuery project, GCS bucket, BigQuery location) of the stand's warehouse."""
    r = load()
    return r["bigquery"]["project"], r["gcs"]["bucket"], r["bigquery"]["location"]


def snowflake() -> dict[str, str]:
    """The stand's Snowflake target: connection, warehouse, database, schema, storage_integration."""
    return dict(load()["snowflake"])


def bq_tmp(name: str) -> str:
    """A disposable BigQuery dataset name — the only kind the sweep may drop."""
    return load()["bigquery"]["tmp_prefix"] + name


def orphaned(name: str) -> bool:
    """Is `name` a test object whose creating process is gone?"""
    m = re.search(load()["test_object_suffix"], name)
    if not m:
        return False
    try:
        os.kill(int(m.group(1)), 0)
    except ProcessLookupError:
        return True
    except (PermissionError, OverflowError, ValueError):
        return False
    return False


def host_tag_of(host: bytes) -> str:
    """The 8-hex FNV-1a tag of a hostname, the value tests/common's `host_tag_of` computes."""
    h = 0x811C9DC5
    for b in host:
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return f"{h:08x}"


def orphaned_here(name: str) -> bool:
    """Is `name` a `<prefix>_h<tag>_<pid>_<n>` object of THIS machine whose creating process is gone?"""
    return re.search(rf"_h{host_tag_of(socket.gethostname().encode())}_[0-9]+_[0-9]+$", name) is not None and orphaned(name)


def _self_test() -> None:
    assert source("postgres")["container"] == "rivet-postgres-1"
    assert bq_tmp("gate").startswith("rivet_tmp_")
    assert all(warehouse()), "the registry names a project, a bucket and a location"
    assert set(snowflake()) == {"connection", "warehouse", "database", "schema", "storage_integration"}
    assert not orphaned("users"), "a persistent fixture is never an orphan"
    assert not orphaned(f"t_{os.getpid()}_3"), "a live process's object is spared"
    dead = 2**22 + 12345
    assert orphaned(f"t_{dead}_1"), "a dead pid's object is swept"
    assert host_tag_of(b"rivet-host") == "a715c858", "the host tag is the FNV-1a tests/common computes"
    here = host_tag_of(socket.gethostname().encode())
    assert orphaned_here(f"hints_xe_h{here}_{dead}_1"), "this machine's dead pid is swept"
    assert not orphaned_here(f"hints_xe_h{here}_{os.getpid()}_1"), "this machine's live pid is spared"
    assert not orphaned_here(f"hints_xe_h{host_tag_of(b'another-host')}_{dead}_1"), "another machine's pid is not judged here"
    assert not orphaned_here(f"hints_xe_{dead}_1"), "an untagged name has no machine to judge it"
    print("registry self-test ok")


if __name__ == "__main__":
    _self_test()
