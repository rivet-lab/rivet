"""The journeys that deliver further: batch and incremental loads into ClickHouse, the CDC cycle with and without a warehouse, `rivet cdc`, and a throttled run."""

from __future__ import annotations

import glob
import json
import os
import signal
import socket
import sqlite3
import subprocess
import threading
import time
from collections import Counter
from collections.abc import Callable
from contextlib import closing
from typing import Self

from .stand import CLICKHOUSE, GCS, Mongo, Postgres, Rows, parquet_rows
from .walk import Walk, wait_for

NOTHING_LISTENS = "127.0.0.1:1"
RUN, LOAD = "run -c rivet.yaml --validate", "load -c rivet.yaml"


def batch_load(w: Walk) -> None:
    """run and load on a schedule, then a damaged and a missing staged file, a load killed at each step, a dead warehouse, and somebody else's table."""
    t, db = w.table("t", 1000), w.database()

    def equal(what: str) -> None:
        """ClickHouse serves the source."""
        w.same(f"{what}: ClickHouse holds the source", w.loaded(db, w.engine.export(t)), w.source(t))

    w.init_load(t, db)
    w.cli("doctor -c rivet.yaml")
    w.cli("check -c rivet.yaml --target clickhouse")
    w.part = "a skipped step"
    w.cli(LOAD, want=(1, 5), why="a load before any run")
    w.part = "happy path"
    w.cli(RUN)
    w.cli(LOAD)
    equal("the first load")
    w.cli("state loads -c rivet.yaml")
    w.check("state loads names the table", CLICKHOUSE.table(db, w.engine.export(t)) in w.out, w.out[-300:])
    w.part = "repeat"
    w.cli(LOAD, why="nothing is new")
    equal("a second load")
    w.part = "happy path"
    w.engine.change(t, 1001)
    w.cli(RUN)
    w.cli(LOAD, why="the next scheduled load")
    equal("after changes")
    w.cli("compact -c rivet.yaml", why="ClickHouse merges by itself")
    equal("after compact")
    w.part = "breakage"
    w.edit(r"cleanup_source: true", "cleanup_source: false")
    served = w.source(t)
    w.engine.change(t, 1010)
    staged = set(GCS.names(w.prefix))
    w.cli(RUN)
    newest = next(o for o in GCS.names(w.prefix) if o.endswith(".parquet") and o not in staged)
    body = GCS.get(newest)
    GCS.put(newest, body[: len(body) // 2])
    w.cli(LOAD, want=(1, 3, 5), why="a staged file is cut short")
    w.same("the table stays as it was", w.loaded(db, w.engine.export(t)), served)
    GCS.remove(newest)
    w.cli(LOAD, want=(1, 2, 3, 5), why="a staged file is gone")
    w.same("the table stays as it was", w.loaded(db, w.engine.export(t)), served)
    GCS.put(newest, body)
    w.cli(LOAD, why="the file is back")
    equal("after the repair")
    for i, point in enumerate(("clickhouse_after_part:0", "clickhouse_full_before_swap_in", "clickhouse_full_after_exchange")):
        w.engine.change(t, 1100 + i * 10)
        w.cli(RUN)
        w.cli(LOAD, want=None, env={"RIVET_TEST_PANIC_AT": point}, why=f"the load dies at {point}")
        w.check("the load died", w.rc != 0, w.rc)
        w.cli(LOAD, why="again")
        equal(f"after a death at {point}")
    w.engine.change(t, 1400)
    w.cli(RUN)
    good = w.config()
    w.write(good.replace(CLICKHOUSE.netloc, NOTHING_LISTENS))
    w.cli(LOAD, want=2, timeout=400, why="ClickHouse does not answer")
    w.write(good)
    w.cli(LOAD, want=1, env={"CLICKHOUSE_PASSWORD": "wrong"}, why="a wrong ClickHouse password")
    w.cli(LOAD, why="all repaired")
    equal("after the outage")
    other = w.table("f", 20)
    name = w.engine.export(other)
    w.init_load(other, db, config="foreign.yaml")
    w.cli("run -c foreign.yaml --validate")
    CLICKHOUSE.query(CLICKHOUSE.statement("foreign table", db=db, t=name))
    CLICKHOUSE.query(CLICKHOUSE.statement("foreign row", db=db, t=name))
    for why in ("rivet did not create the table", "the refusal repeats"):
        w.cli("load -c foreign.yaml", want=5, code="RIVET_LOAD_TARGET_NOT_RIVETS", why=why)
    w.check("somebody else's table is untouched", CLICKHOUSE.query(f"SELECT * FROM {db}.`{name}`").strip() == "77\tmine")
    CLICKHOUSE.query(CLICKHOUSE.statement("drop foreign table", db=db, t=name))
    w.cli("load -c foreign.yaml", why="the way out: the table is gone")
    w.same("ClickHouse holds the source", w.loaded(db, name), w.source(other))


def incremental_load(w: Walk) -> None:
    """Incremental runs into a ClickHouse view, one load skipped between two runs, and everything twice."""
    t, db = w.table("t", 500), w.database()
    name = w.engine.export(t)
    w.init_load(t, db, "--mode incremental")
    w.cli(RUN)
    w.cli(LOAD)
    w.same("the first load holds the source", w.loaded(db, name), w.source(t))
    for k, skipped in ((501, False), (521, True), (541, False)):
        w.part = "a skipped load" if skipped else "happy path"
        w.engine.insert(t, k, k + 19)
        w.engine.sql(f"UPDATE {t} SET note='u{k}', updated_at={w.engine.touched.format(k=k)} WHERE id={k % 7 + 1} OR id>={k};")
        w.cli(RUN, why=f"batch {k}")
        if not skipped:
            w.cli(LOAD, why=f"batch {k}")
            w.same(f"batch {k}: the view holds the source", w.loaded(db, name), w.source(t))
    w.part = "repeat"
    w.cli(LOAD)
    w.cli(RUN)
    w.cli(LOAD)
    w.same("the view holds the source once", w.loaded(db, name), w.source(t))


class CutAtInsert:
    """A TCP hop to ClickHouse that goes away at the first INSERT, before or after the server has it."""

    def __init__(self, after: bool) -> None:
        """Listen on a free port."""
        self.after, self.dead, self.cuts = after, False, 0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        """Stop listening."""
        self.listener.close()

    def _accept(self) -> None:
        """Serve connections until the cut, then close each one at once."""
        while True:
            try:
                c, _ = self.listener.accept()
            except OSError:
                return
            if self.dead:
                c.close()
            else:
                threading.Thread(target=self._serve, args=(c,), daemon=True).start()

    def _back(self, server: socket.socket, client: socket.socket) -> None:
        """Copy the server's answers until the cut."""
        try:
            while (d := server.recv(65536)) and not self.dead:
                client.sendall(d)
        except OSError:
            pass
        client.close()

    def _serve(self, client: socket.socket) -> None:
        """Copy the client's requests; the first INSERT cuts the line."""
        host, port = CLICKHOUSE.netloc.split(":")
        with closing(socket.create_connection((host, int(port)))) as server, closing(client):
            threading.Thread(target=self._back, args=(server, client), daemon=True).start()
            try:
                while (d := client.recv(65536)) and not self.dead:
                    if b"INSERT" in d.upper():
                        self.cuts, self.dead = self.cuts + 1, True
                        if self.after:
                            server.sendall(d)
                            time.sleep(1.5)
                        return
                    server.sendall(d)
            except OSError:
                pass


def load_outage(w: Walk) -> None:
    """ClickHouse goes away in the middle of a load, before and after it took the INSERT; then two loads at once."""
    t, db = w.table("t", 600), w.database()
    name = w.engine.export(t)
    w.init_load(t, db)
    w.edit(r"cleanup_source: \w+", "cleanup_source: false")
    w.cli(RUN)
    w.cli(LOAD)
    served, good = w.source(t), w.config()
    w.same("ClickHouse holds the source", w.loaded(db, name), served)
    w.engine.change(t, 701)
    w.cli(RUN)
    w.part = "breakage"
    for after in (False, True):
        when = "after" if after else "before"
        with CutAtInsert(after) as hop:
            w.write(good.replace(CLICKHOUSE.netloc, f"127.0.0.1:{hop.port}"))
            w.cli(LOAD, want=2, timeout=280, why=f"the line is cut {when} the INSERT arrived")
            w.check(f"the cut {when} the INSERT happened once", hop.cuts == 1, hop.cuts)
        w.same(f"the served table is whole after the cut {when} the INSERT", w.loaded(db, name), served)
    w.write(good)
    w.cli(LOAD, why="the line is back")
    w.same("ClickHouse holds the source again", w.loaded(db, name), w.source(t))
    w.part = "two loads at once"
    w.engine.change(t, 711)
    w.cli(RUN)
    both = [subprocess.Popen([str(w.rivet), "--lock-wait", "0", *LOAD.split()], cwd=w.dir, env=w.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) for _ in range(2)]
    w.children += both
    said = [p.communicate(timeout=200)[0] for p in both]
    codes = sorted(p.returncode for p in both)
    w.check("one loads and the other loads or is told to wait", codes in ([0, 0], [0, 2]), f"{codes}: {said[0][-200:]} {said[1][-200:]}")
    w.same("ClickHouse holds the source once", w.loaded(db, name), w.source(t))


def folded(w: Walk) -> Rows:
    """The live state the CDC files spell: the snapshot, then every change in run and stream order, the last one of a key winning."""
    snapshot = parquet_rows([p for p in w.parts() if "/snapshot/" in p], w.mongo)
    state = Rows(dict(snapshot.by_id), snapshot.duplicates)
    changes = sorted((p for p in w.parts() if "/snapshot/" not in p), key=lambda p: p.rsplit("/", 1)[-1])
    key = "_id" if isinstance(w.engine, Mongo) else "id"
    import duckdb

    with closing(duckdb.connect()) as c:
        for path in changes:
            for i, (op, k) in enumerate(c.execute(f"SELECT __op, {key} FROM read_parquet(?)", [path]).fetchall()):
                if op == "delete":
                    state.by_id.pop(int(k), None)
                else:
                    state.by_id.update(parquet_rows([path], w.mongo, f"LIMIT 1 OFFSET {i}").by_id)
    return state


def cdc_cycle(w: Walk) -> None:
    """Snapshot, changes, run and load over and over; then crashes, kills, two runs at once, a damaged checkpoint, a TRUNCATE and a lost slot."""
    t, db = w.table("t", 1000), w.database()
    name = w.engine.loaded(t)
    w.init_load(t, db, "--mode cdc")
    w.cli("check -c rivet.yaml")
    w.cli("doctor -c rivet.yaml")
    w.cli("plan -c rivet.yaml", want=(0, 1), why="a stream leaves nothing to plan")

    def served(what: str) -> None:
        """ClickHouse serves the source."""
        w.same(f"{what}: ClickHouse without the deleted keys holds the source", w.loaded(db, name), w.source(t))

    def cycle(what: str) -> None:
        """run, load, compare."""
        w.engine.settle()
        w.cli(RUN, why=what)
        w.cli(LOAD, why=what)
        served(what)

    cycle("the snapshot")
    w.engine.change(t, 1001, True)
    cycle("an insert, an update, a delete")
    w.cli("compact -c rivet.yaml", why="ClickHouse merges by itself")
    served("after compact")
    w.cli("validate -c rivet.yaml")
    w.part = "repeat"
    cycle("an empty cycle")
    w.cli(LOAD, why="a second load")
    served("a second load")
    w.part = "a skipped step"
    w.engine.change(t, 1010, True)
    w.engine.settle()
    w.cli(RUN, why="no load after it")
    w.engine.change(t, 1020, True)
    cycle("one load for two runs")
    w.engine.change(t, 1030, True)
    w.cli(LOAD, why="a load without a new run")
    cycle("the run and the load after it")
    w.part = "breakage: a crash"
    for k, point in ((1040, "cdc_after_flush_before_ack"), (1050, "cdc_after_ack")):
        w.engine.change(t, k, True)
        w.engine.settle()
        w.cli(RUN, want=None, env={"RIVET_TEST_PANIC_AT": point}, why=f"the process dies at {point}")
        w.check(f"the run died at {point}", w.rc != 0, w.rc)
        cycle(f"after a death at {point}")
    for k, sig in ((1060, signal.SIGKILL), (1070, signal.SIGTERM)):
        w.engine.change(t, k, True)
        w.engine.settle()
        p = w.start("run -c rivet.yaml", {"RIVET_TEST_PAUSE_AT": "cdc_after_parts_before_ack:20000"})
        wait_for(lambda p=p: p.poll() is not None or "pausing" in w.background(), 60)
        w.check(f"{sig.name} lands inside the stream", p.poll() is None and "pausing" in w.background(), w.background()[-200:])
        p.send_signal(sig)
        w.check(f"{sig.name} leaves no exit 0", p.wait(60) != 0, p.returncode)
        cycle(f"after {sig.name}")
    w.engine.change(t, 1080, True)
    w.engine.settle()
    w.cli(RUN, why="before the killed load")
    w.cli(LOAD, want=None, env={"RIVET_TEST_PANIC_AT": "load_after_append"}, why="the load dies after its insert")
    w.check("the load died", w.rc != 0, w.rc)
    w.cli(LOAD, why="again")
    served("after a load that died")
    w.part = "breakage: a second run"
    p = w.start("run -c rivet.yaml", {"RIVET_TEST_PAUSE_AT": "cdc_after_open:8000"})
    wait_for(lambda p=p: p.poll() is not None or "pausing" in w.background(), 60)
    w.cli("--lock-wait 0 run -c rivet.yaml", want=2, code="RIVET_STATE_RUN_IN_PROGRESS", why="a run is under way")
    w.check("the other run was alive", p.poll() is None)
    p.wait(120)
    w.part = "breakage: the checkpoint"
    w.check("no checkpoint file is written", not glob.glob(f"{w.dir}/**/*.ckpt*", recursive=True))
    damaged_position(w, t, cycle)
    w.cli("validate -c rivet.yaml", why="at the end")
    if w.engine.truncates:
        w.part = "breakage: TRUNCATE"
        w.engine.sql(f"TRUNCATE TABLE {t};", True)
        for why in ("the source was truncated", "the refusal repeats"):
            w.cli("run -c rivet.yaml", want=5, code="RIVET_SOURCE_CDC_TRUNCATED", why=why)
    if isinstance(w.engine, Postgres):
        w.part = "breakage: the slot is gone"
        w.engine.drop_slots(f"%{t}%")
        w.cli("run -c rivet.yaml", want=5, why="somebody dropped the slot")


def damaged_position(w: Walk, t: str, cycle: Callable[[str], None]) -> None:
    """A position cut short in the state, then its row gone: a refusal that repeats, and a stream that goes on once it is back."""
    def stored(sql: str, *args: object) -> list[tuple]:
        """The rows `sql` gives on the state of the config."""
        with closing(sqlite3.connect(w.state)) as c, c:
            return c.execute(sql, args).fetchall()

    def kept() -> list[tuple]:
        """Every kept position."""
        return stored("SELECT rowid, * FROM cdc_position WHERE position IS NOT NULL")

    w.check("the state keeps one position", len(kept()) == 1, kept())
    [(whole,)] = stored("SELECT position FROM cdc_position WHERE position IS NOT NULL")
    w.engine.change(t, 1090, True)
    w.engine.settle()
    stored("UPDATE cdc_position SET position = ? WHERE position IS NOT NULL", whole[: len(whole) // 2])
    for why in ("the position is cut short", "the refusal repeats"):
        w.cli("run -c rivet.yaml", want=5, code="RIVET_SOURCE_CDC_CHECKPOINT_INVALID", why=why)
    stored("UPDATE cdc_position SET position = ? WHERE position IS NOT NULL", whole)
    cycle("the position is back")
    [row] = kept()
    w.engine.change(t, 1100, True)
    w.engine.settle()
    stored("DELETE FROM cdc_position")
    if isinstance(w.engine, Postgres):
        cycle("the position was removed, the slot holds it")
        return
    w.cli("run -c rivet.yaml", want=5, code="RIVET_SOURCE_CDC_CHECKPOINT_INVALID", why="the position was removed")
    stored("DELETE FROM cdc_position")
    stored(f"INSERT INTO cdc_position VALUES ({', '.join('?' * (len(row) - 1))})", *row[1:])
    cycle("the removed position is back")


def cdc_files(w: Walk) -> None:
    """CDC into files read by DuckDB, and a change file cut short and removed."""
    t = w.table("t", 200)
    w.init(t, "--mode cdc")
    w.engine.settle()
    w.cli(RUN, want=None, env={"RIVET_TEST_PANIC_AT": "after_file_write"}, why="the first run dies after it wrote a file")
    w.check("the first run died", w.rc != 0, w.rc)
    w.cli("validate -c rivet.yaml", want=3, code="RIVET_VERIFY_DELIVERY_UNFINISHED", why="the baseline was cut off")
    for k in (0, 1001, 1011):
        if k:
            w.engine.change(t, k, True)
        w.engine.settle()
        w.cli(RUN, why=f"batch {k}")
        w.same(f"batch {k}: the folded files hold the source", folded(w), w.source(t))
    w.cli("validate -c rivet.yaml")
    w.part = "breakage"
    changes = next(p for p in w.parts() if "/snapshot/" not in p)
    with open(changes, "rb") as f:
        body = f.read()
    write(changes, body[: len(body) // 2])
    w.cli("validate -c rivet.yaml", want=3, code="RIVET_VERIFY_", why="a change file is cut short")
    os.remove(changes)
    w.cli("validate -c rivet.yaml", want=3, code="RIVET_VERIFY_", why="a change file is gone")
    write(changes, body)
    w.cli("validate -c rivet.yaml", why="the file is back")


def write(path: str, body: bytes) -> None:
    """Replace the bytes of one file."""
    with open(path, "wb") as f:
        f.write(body)


def operations(paths: list[str]) -> Counter[str]:
    """How many changes of each kind the files hold."""
    if not paths:
        return Counter()
    import duckdb

    with closing(duckdb.connect()) as c:
        return Counter(dict(c.execute("SELECT __op, count(*) FROM read_parquet(?,union_by_name=true) GROUP BY 1", [paths]).fetchall()))


def cdc_command(w: Walk) -> None:
    """`rivet cdc` into files and onto stdout, a table that is not there, and a damaged checkpoint."""
    t = w.table("t", 50)
    server = w.engine.cdc_flags.format(t=t)
    base = f"cdc --source-env DATABASE_URL --table {w.engine.cdc_table(t)}{server} --checkpoint ./c.ckpt"
    into, position = f"{base} --output ./out", w.dir / "c.ckpt"
    w.cli(into, why="the first start sets the position")
    before = operations(w.all_parts("out"))
    w.engine.change(t, 101, True)
    w.engine.settle()
    w.cli(into)
    got, source = operations(w.all_parts("out")) - before, w.source(t)
    w.check("the files hold 3 inserts, 2 updates and 1 delete", got == Counter(insert=3, update=2, delete=1), dict(got))
    arrived = parquet_rows(w.all_parts("out"), w.mongo, "WHERE __op<>'delete'")
    wrong = [k for k in (1, 2, 101, 102, 103) if arrived.by_id.get(k) != source.by_id[k]]
    w.check("the changed rows equal the source", not wrong, [(arrived.by_id.get(k), source.by_id[k]) for k in wrong[:2]])
    w.part = "repeat"
    files = len(w.all_parts("out"))
    w.cli(into, why="nothing is new")
    w.check("no new file", len(w.all_parts("out")) == files, len(w.all_parts("out")))
    w.part = "onto stdout"
    w.engine.change(t, 111, True)
    w.engine.settle()
    w.cli(base)
    events = [json.loads(line) for line in w.out.splitlines() if line.startswith("{")]
    w.check("6 changes, one JSON each", len(events) == 6, len(events))
    w.part = "breakage"
    w.cli(f"cdc --source-env DATABASE_URL --table ow_absent{server} --checkpoint ./d.ckpt --output ./other", want=1 if w.mongo else (1, 5), code="RIVET_SOURCE_COLLECTION_NOT_FOUND" if w.mongo else "",
          why="no such table")
    if position.exists():
        whole = position.read_bytes()
        w.engine.change(t, 121, True)
        w.engine.settle()
        position.write_bytes(b"{}x")
        w.cli(into, want=5, code="RIVET_SOURCE_CDC_CHECKPOINT_INVALID", why="a damaged checkpoint")
        position.write_bytes(whole)
        w.cli(into, why="the checkpoint is back")
        w.check("the changes made meanwhile arrived", len(w.all_parts("out")) > files)


def throttled(w: Walk) -> None:
    """`tuning.throttle_ms` slows the source read: 60 rows, 5 a batch, half a second a batch."""
    t = w.table("t", 60)
    w.init(t)
    w.slow(500, 5)
    if w.mongo:
        w.edit(r"(  type: mongo\n)", r"\1  mongo: { page_size: 5 }\n", "slow.yaml", "page_size: 5")
    began = time.monotonic()
    w.cli("run -c slow.yaml --validate")
    took = time.monotonic() - began
    w.check("the run takes at least 3 s", took >= 3, f"{took:.1f} s")
