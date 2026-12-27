"""How many requests a plain export of 1 and of 20 small tables sends to its source, held to a ceiling per engine."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import urllib.parse
from pathlib import Path

from .core import run
from .engines import sql
from .perf import _CountingProxy, _PgRequests, _Turns
from .typed_seed import stand_url

TABLES = (1, 20)
CEILING = {  # ratchet-pin: source-requests-ceiling (review 2027-02-01) sum
    "postgres": [63, 1260], "mysql": [38, 665], "mssql": [40, 800], "oracle": [40, 800], "mongo": [23, 460],
}  # ratchet-pin: end
ROWS = 100


def _name(i: int) -> str:
    """The table of export `i`, one set per process."""
    return f"req_{os.getpid()}_{i}"


def _statements(engine: str, i: int) -> list[str]:
    """What creates and fills table `i`."""
    t = _name(i)
    if engine == "mongo":
        return [f"db.{t}.insertMany(Array.from({{length: {ROWS}}}, (_, n) => ({{_id: n, v: 'v'}})))"]
    key = "NUMBER(18)" if engine == "oracle" else "BIGINT"
    text = "VARCHAR2(20)" if engine == "oracle" else "VARCHAR(20)"
    rows = " UNION ALL ".join(f"SELECT {n}, 'v'" + (" FROM dual" if engine == "oracle" else "") for n in range(ROWS))
    return [f"CREATE TABLE {t} (id {key} PRIMARY KEY, v {text})", f"INSERT INTO {t} {rows}"]


def _drop(engine: str, i: int) -> str:
    """What drops table `i`."""
    return f"db.{_name(i)}.drop()" if engine == "mongo" else f"DROP TABLE {_name(i)}"


def _config(engine: str, tables: int) -> dict[str, object]:
    """A plain full export of the first `tables` tables."""
    source: dict[str, object] = {"type": engine, "url_env": "RIVET_REQUESTS_URL"}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
    return {"source": source, "exports": [
        {"name": _name(i), "table": _name(i), "mode": "full", "format": "parquet",
         "destination": {"type": "local", "path": f"./out/{_name(i)}/"}} for i in range(tables)]}


def requests(binary: Path, engine: str, url: str, tables: int) -> int:
    """The requests one run of `binary` over `tables` tables sent, counted by a proxy in front of the source."""
    u = urllib.parse.urlsplit(url)
    proxy = _CountingProxy((u.hostname or "127.0.0.1", u.port or 0), _PgRequests if engine == "postgres" else _Turns)
    login = u.netloc.rpartition("@")[0]
    via = urllib.parse.urlunsplit(u._replace(netloc=f"{login}@127.0.0.1:{proxy.port}" if login else f"127.0.0.1:{proxy.port}"))
    try:
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "c.yaml").write_text(json.dumps(_config(engine, tables)))
            p = run([str(binary), "run", "-c", "c.yaml"], cwd=Path(d), timeout=120,
                    env={"RIVET_REQUESTS_URL": via, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""})
            wrote = len({f.parent for f in Path(d).glob("out/*/*.parquet")})
        if p.returncode or wrote != tables:
            raise RuntimeError(f"{engine}: the run over {tables} tables failed or wrote {wrote}: {(p.stderr or '')[-400:]}")
        return proxy.requests
    finally:
        proxy.close()


def over(engine: str, counted: dict[int, int]) -> list[str]:
    """Every count above the engine's ceiling."""
    return [f"{engine}: {counted[n]} requests for {n} table(s) > ceiling {top}"
            for n, top in zip(TABLES, CEILING[engine], strict=True) if counted[n] > top]


def main(argv: list[str]) -> int:
    """`source_requests ENGINE BINARY`: exit 1 when a run asks the source more than its ceiling."""
    engine, binary = argv[0], Path(argv[1]).resolve()
    url = stand_url(engine)
    if engine == "mongo":
        url = urllib.parse.urlunsplit(urllib.parse.urlsplit(url)._replace(path="/rivet"))
    made = 0
    try:
        for i in range(max(TABLES)):
            made = i + 1
            for s in _statements(engine, i):
                if (p := sql(engine, url, s)).returncode:
                    raise RuntimeError(f"{engine}: {s[:60]}: {(p.stderr or p.stdout or '')[-300:]}")
        counted = {n: requests(binary, engine, url, n) for n in TABLES}
    finally:
        for i in range(made):
            sql(engine, url, _drop(engine, i))
    print(f"{engine}: " + ", ".join(f"{n} table(s) {c}" for n, c in counted.items()))
    worse = over(engine, counted)
    print("\n".join(worse))
    return 1 if worse else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
