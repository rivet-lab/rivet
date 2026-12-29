"""How many requests a plain export of 1 and of 20 tables sends to its source, held to a ceiling per engine."""

from __future__ import annotations

import json
import sys
import tempfile
import urllib.parse
from pathlib import Path

from .core import run
from .live_owners import SOURCE_ENGINES
from .perf import _CountingProxy, _PgRequests, _Turns
from .typed_seed import stand_url

TABLES = (1, 20)
SEEDED = "rivet_type_matrix"
MONGO_SEEDED = "done"
CEILING = dict(zip(SOURCE_ENGINES, (  # ratchet-pin: source-requests-ceiling (review 2027-02-01) sum
    (85, 1700), (38, 665), (40, 800), (50, 1000), (23, 460),
), strict=True))  # ratchet-pin: end


def _config(engine: str, tables: int) -> dict[str, object]:
    """`tables` plain full exports of the seeded table."""
    source: dict[str, object] = {"type": engine, "url_env": "RIVET_REQUESTS_URL"}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
    return {"source": source, "exports": [
        {"name": f"e{i}", "table": MONGO_SEEDED if engine == "mongo" else SEEDED, "mode": "full", "format": "parquet",
         "destination": {"type": "local", "path": f"./out/e{i}/"}} for i in range(tables)]}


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
        url = urllib.parse.urlunsplit(urllib.parse.urlsplit(url)._replace(path="/rivet_seeded"))
    counted = {n: requests(binary, engine, url, n) for n in TABLES}
    print(f"{engine}: " + ", ".join(f"{n} table(s) {c}" for n, c in counted.items()))
    worse = over(engine, counted)
    print("\n".join(worse))
    return 1 if worse else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
