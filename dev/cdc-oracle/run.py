#!/usr/bin/env python3
"""Run one differential scenario: rivet and Debezium over the SAME window.

Window alignment is the whole point of this script. The first hand-run produced
four spurious `debezium-only` rows purely because Debezium's slot was created
before rivet's, so the opening batch fell in one window and not the other. A
harness that reports legitimate timing skew as a difference gets muted within a
week, so both cursors are established BEFORE any change is applied:

    create table -> create publication -> create BOTH slots -> start Debezium
    -> wait until it is streaming -> apply changes -> run rivet -> compare

The wait matters as much as the ordering. Debezium's slot exists from the moment
`CREATE_REPLICATION_SLOT` returns, but the connector only begins consuming once
it has finished starting; applying changes before that is safe (the slot retains
them) while applying them before the SLOT exists is not.
"""
import argparse, os, re, shutil, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from servers import MID_RUN, Names, Server, sh  # noqa: E402

SINK_IMAGE = "python:3.12.13-slim@sha256:423ed6ab25b1921a477529254bfeeabf5855151dc2c3141699a1bfc852199fbf"
SCENARIOS = ("crud", "mid-stream-table", "key-update", "wide-txn", MID_RUN)


def _write_cfg(work, server: Server, names: Names, scenario: str, ckpt, out) -> str:
    """One rivet config writer, for the anchoring run and the scenario run, so the anchor anchors the thing being measured."""
    src, tbl, cdc_opts = server.source(names, ckpt)
    cfg = os.path.join(work, "rivet.yaml")
    with open(cfg, "w") as f:
        f.write(f"""source: {src}
exports:
  - name: {names.table}_{scenario.replace('-', '_')}
    table: {tbl}
    mode: cdc
    format: parquet
    cdc: {cdc_opts}
    destination: {{ type: local, path: {out} }}
""")
    return cfg


def _fresh_work(path: str) -> str:
    """An empty, world-writable work dir the Debezium container (a different uid) can write its offsets and schema history into."""
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)
    os.chmod(path, 0o777)
    return path


def _run_over_a_late_change(server: Server, binary: str, cfg: str, table: str, work: str) -> None:
    """One bounded run held just after it opened while a change is committed; the source is quiet from there on."""
    marker = os.path.join(work, "run.open")
    env = {**os.environ, "RIVET_TEST_PAUSE_AT": "cdc_after_open:10000", "RIVET_TEST_PAUSE_MARKER": marker}
    with open(os.path.join(work, "held_run.log"), "w+") as log:
        run = subprocess.Popen([binary, "run", "--config", cfg], env=env, stdout=log, stderr=log)
        while not os.path.exists(marker) and run.poll() is None:
            time.sleep(0.1)
        if run.poll() is None:
            server.late_change(table)
        if run.poll() is not None:
            raise SystemExit("the run ended before the late change was committed")
        if run.wait() != 0:
            log.seek(0)
            raise SystemExit(f"rivet run failed: {log.read()[-800:]}")
    server.captured(table)


def main() -> int:
    ap = argparse.ArgumentParser()
    servers = Server.every()
    ap.add_argument("--engine", default="postgres", choices=servers)
    ap.add_argument("--table", default="oracle_t")
    ap.add_argument("--scenario", default="crud",
                    choices=[*SCENARIOS, *(s for server in servers.values() for s in server.own_scenarios)],
                    help="which change pattern to drive through both tools")
    ap.add_argument("--work", default="/tmp/cdc-oracle")
    ap.add_argument("--keep", action="store_true", help="leave the stand fixtures in place")
    a = ap.parse_args()
    server = servers[a.engine]
    if a.scenario not in (*SCENARIOS, *server.own_scenarios):
        ap.error(f"--scenario {a.scenario} is a shape only {' / '.join(e for e, other in servers.items() if a.scenario in other.own_scenarios)} has")

    t = a.table
    work = _fresh_work(os.path.join(a.work, a.engine, a.table, a.scenario))
    names = Names(t, f"dbz_{t}", f"riv_{t}", f"pub_{t}")
    # Hyphens, NOT underscores: an underscore is illegal in a hostname per RFC 952,
    # and Debezium's http sink rejects the URL with `unsupported URI` — a message
    # that names the URI without saying which character offends. Cost three runs.
    safe = t.replace("_", "-")
    # The SCENARIO is part of the identity, same as the work dir: named from the
    # table alone, a leftover `srv-oracle-t` from the previous scenario made the
    # next one die on `Conflict. The container name is already in use` — a harness
    # failure that reads as an engine problem. Slots and publications key off the
    # table on purpose (they are server objects the scenario's own SQL manages).
    scen = a.scenario.replace("_", "-")
    sink, srv = f"sink-{safe}-{scen}", f"srv-{safe}-{scen}"
    # And remove a stale pair before starting: a run killed mid-flight (Ctrl-C, a
    # timeout) leaves them behind, and the next run must not inherit its capture.
    for c in (sink, srv):
        subprocess.run(["docker", "rm", "-f", c], capture_output=True)

    net = os.environ.get("CDC_ORACLE_NET") or server.network()
    ckpt = os.path.join(work, "rivet.ckpt")

    def cleanup():
        """Remove the two containers, what the run left on the source and rivet's position."""
        sh("docker", "rm", "-f", sink, srv, check=False)
        server.clean(names)
        state = os.path.join(work, ".rivet_state.db")
        moved = ckpt + ".moved-to-state"
        subprocess.run(["rm", "-f", ckpt, ckpt + ".owner", moved, state, state + "-wal", state + "-shm"], check=False)

    cleanup()
    # AFTER the stale-state cleanup, never before: cleanup() also removes the
    # dedicated server (it IS stale state from a prior run), so creating first
    # meant the start-call silently destroyed the just-created server and the
    # first mysql() died with "No such container" — masked, on the first cut,
    # by the finally-cleanup's own crash.
    server.stand_up(net)
    try:
        # 1. fixture, and rivet's cursor, BEFORE any change.
        #
        # The engines pin their cursor differently and that is the whole alignment
        # question: PostgreSQL's slot is a server-side object created here, while
        # MySQL has NO server-side anchor — its checkpoint is a file, written by
        # the first run. So MySQL gets an anchoring run before the scenario, which
        # is the same guarantee reached by the other of the two documented anchor
        # models (see the process rules on per-engine anchors).
        server.fixture(names)

        # 3. sink inside the stand's network: host.docker.internal did not carry
        #    the traffic, addressing the receiver by container name does.
        subprocess.run(["cp", os.path.join(HERE, "sink.py"), work], check=True)
        sh("docker", "run", "-d", "--name", sink, "--network", net,
           "-v", f"{work}:/data", "-e", "DBZ_SINK_OUT=/data/debezium.jsonl", "-e", "DBZ_SINK_HEADERS=1",
           SINK_IMAGE, "python", "/data/sink.py")

        props = f"""debezium.sink.type=http
debezium.sink.http.url=http://{sink}:8088/events
debezium.format.value=json
debezium.format.value.schemas.enable=false
debezium.format.key=json
debezium.format.key.schemas.enable=false
{server.connector(names)}
debezium.source.offset.storage.file.filename=/data/offsets.dat
debezium.source.offset.flush.interval.ms=1000
debezium.source.snapshot.mode=no_data
quarkus.log.level=WARN
"""
        with open(os.path.join(work, "application.properties"), "w") as f:
            f.write(props)
        started_ms = server.clock_ms()
        sh("docker", "create", "--name", srv, "--network", net,
           "-v", f"{work}:/data", server.reference_image)
        sh("docker", "cp", os.path.join(work, "application.properties"),
           f"{srv}:/debezium/config/application.properties")
        sh("docker", "start", srv)

        # 4. wait for the connector to be STREAMING, not merely for the container
        #    to be up. Refuses rather than proceeding: a scenario run against a
        #    dead reference is the silent-agreement case this harness forbids.
        for _ in range(60):
            time.sleep(2)
            st = sh("docker", "ps", "-q", "--filter", f"name={srv}", check=False).stdout.strip()
            if not st:
                # The MESSAGE is near the start of the JSON log line and the stack
                # frames are the tail — printing the tail shows only frames and
                # diagnoses nothing, which cost two runs here.
                raw = sh("docker", "logs", srv, check=False)
                blob = (raw.stdout or "") + (raw.stderr or "")
                msgs = re.findall(r'"message"\s*:\s*"(.*?)"', blob)
                why = "\n".join(dict.fromkeys(m[:300] for m in msgs[-6:])) or blob[:600]
                raise SystemExit(f"Debezium exited before streaming:\n{why}")
            if server.streaming(names, work, started_ms):
                break
        else:
            raise SystemExit("Debezium never became active on its slot")

        # 4b. STREAMING liveness, end to end — mysql only. The Binlog Dump
        # thread proves a dump CONNECTION, not delivery: on the shared
        # mysql-cdc server the connector intermittently stalls right after
        # attach (its own log warns "server has purged some binlogs"), the
        # drain then quiesces on schema events alone, and an empty reference
        # reads as 4 rivet-only rows — a harness race reported as a finding
        # (the exact class the mssql fixed-sleep comment below describes;
        # measured 2026-08-29: 3 consecutive DISAGREE, then AGREE under a log
        # tail). A probe row through a SEPARATE included table (excluded from
        # the comparison by compare.py's `%_probe` filter) proves the pipe
        # delivers DATA before the scenario is allowed to start.
        if not server.keeps_start:
            # A per-run key, so a leaked probe table from an interrupted run
            # cannot make the next INSERT a duplicate-key failure (which
            # mysql() turns into SystemExit -> a SKIPPED gate cell).
            probe_key = int(time.time() * 1000)
            server.probe(t, probe_key)
            probe_jsonl = os.path.join(work, "debezium.jsonl")
            # 300s, not 120: measured 2026-08-29 on the shared mysql-cdc
            # (weeks of accumulated test tables), the connector takes 2-4
            # MINUTES from Binlog-Dump-attach to actually delivering row
            # events — a manual insert flowed only ~3.5min after start. The
            # probe's whole point is to absorb that warmup instead of letting
            # the 6s drain quiescence grade it as 4 rivet-only rows.
            # 300s only for a SHARED server (measured warmup there ranged into
            # minutes); on the dedicated one the probe lands in seconds, and a
            # long ceiling would just turn a broken stand into a 5-minute hang
            # inside a 900s gate cell.
            for _ in range(server.probe_looks):
                if os.path.exists(probe_jsonl):
                    with open(probe_jsonl) as fh:
                        # Mongo's flattened events carry the op as `__op`.
                        if any(str(probe_key) in ln and ('"op"' in ln or '"__op"' in ln)
                               for ln in fh):
                            break
                time.sleep(2)
            else:
                # FACTS, not just a refusal: which is the ONE line that tells a
                # harness race from a genuinely broken reference (the original
                # diagnosis needed "server has purged some binlogs" out of the
                # container log, read by hand).
                blob = subprocess.run(["docker", "logs", srv],
                                      capture_output=True, text=True).stdout + \
                       subprocess.run(["docker", "logs", srv],
                                      capture_output=True, text=True).stderr
                msgs = [m for m in re.findall(r'"message":"(.*?)"', blob)][-6:]
                delivered = sum(1 for _ in open(probe_jsonl)) if os.path.exists(probe_jsonl) else 0
                tables = sorted(set(re.findall(r'"table":"([^"]+)"', 
                    open(probe_jsonl).read() if os.path.exists(probe_jsonl) else "")))
                # A MARKER on stdout the gate can grade: a bare SystemExit
                # lands in the gate's catch-all and becomes a non-blocking
                # SKIP, so the whole differential for an engine could vanish
                # silently — the same class of loss the harness exists to
                # catch, one layer up (critic RED-proof, 2026-08-29).
                print("REFERENCE-STALLED: the reference pipe never delivered "
                      "the liveness probe", flush=True)
                raise SystemExit(
                    f"Debezium never delivered the {a.engine} liveness probe — the "
                    "reference pipe is stalled; refusing to run a scenario that "
                    "would report the stall as a rivet finding.\n"
                    f"  reference lines delivered: {delivered}\n"
                    f"  source tables seen: {tables or '(none)'}\n"
                    "  last connector messages:\n    "
                    + "\n    ".join(dict.fromkeys(m[:200] for m in msgs)))

        # 5. the scenario — applied through the engine's own client
        binary = os.environ.get("RIVET_BIN", "./target/debug/rivet")
        if server.anchored_by_a_run:
            # MySQL has no server-side anchor: the checkpoint file IS the cursor,
            # and it is written by a run. Anchor BEFORE the scenario so both tools
            # start from the same point.
            _anchor_cfg = _write_cfg(work, server, names, a.scenario, ckpt, os.path.join(work, "anchor_out"))
            subprocess.run([binary, "run", "--config", _anchor_cfg],
                           capture_output=True, text=True)
        server.scenario(a.scenario, t)
        # Wait for the SOURCE to have made the changes readable, then let the
        # reference flush. A fixed sleep produced an intermittent false
        # disagreement on SQL Server: its capture job is asynchronous, and 75
        # changes did not always reach the change table within 8s — the second run
        # of the identical scenario agreed. A harness that reports its own race as
        # a finding is worse than none, so the wait is on the engine's own
        # progress marker where it has one.
        server.captured(t)
        out = os.path.join(work, "rivet_out")
        subprocess.run(["rm", "-rf", out], check=False)
        cfg = _write_cfg(work, server, names, a.scenario, ckpt, out)
        if a.scenario == MID_RUN:
            _run_over_a_late_change(server, binary, cfg, t, work)
        # Wait for the REFERENCE to stop producing, not for a clock. A fixed 8s
        # flush let Debezium deliver 30 of 100 changes on a 75-change SQL Server
        # scenario, and the 63 resulting `rivet-only` rows read as a finding
        # against rivet when the truth was that the reference had not finished.
        # Quiescence is the honest signal: stop when the capture has not grown for
        # three consecutive checks.
        jsonl = os.path.join(work, "debezium.jsonl")
        stable, last = 0, -1
        for _ in range(60):
            time.sleep(2)
            n = sum(1 for _ in open(jsonl)) if os.path.exists(jsonl) else 0
            stable = stable + 1 if n == last and n > 0 else 0
            last = n
            if stable >= 3:
                break
        else:
            print(f"warning: reference never quiesced (last count {last})", file=sys.stderr)

        # 6. rivet over the same window
        r = subprocess.run([binary, "run", "--config", cfg], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout[-800:], r.stderr[-800:], file=sys.stderr)
            raise SystemExit("rivet run failed")

        # 7. compare — the guard inside refuses a silent capture
        argv = ([sys.executable, os.path.join(HERE, "compare.py"),
                               "--rivet-dir", out,
                               "--debezium-jsonl", os.path.join(work, "debezium.jsonl"),
                               # The liveness probe's own table, by EXACT name:
                               # its events are harness plumbing on the
                               # reference side and must not read as a finding.
                               *(["--exclude-table", server.probe_table(t)]
                                 if not server.keeps_start else []),
                               # MongoDB's key is `_id` on both sides — rivet writes
                               # it under that name and Debezium's after-document
                               # carries it likewise.
                               "--key", server.key,
                               # Compare the VALUE too — ON by default as of
                               # 2026-08-25. Without it the harness is blind to cell
                               # corruption: a parquet with 100% of a column NULLed
                               # reports AGREE, measured, and says so in its own
                               # output now.
                               #
                               # It was opt-in because the DELETE path "compared
                               # unequal". Diagnosing that turned up two defects in
                               # the COMPARISON, not in either tool: (1) the two
                               # views projected columns in different orders and
                               # EXCEPT compares by POSITION, so with values on, all
                               # four rows of a four-row scenario reported as
                               # both-sides-only; (2) a DELETE carries its image in
                               # `before`, not `after`, so rivet's before-image was
                               # compared against NULL. Both fixed; PostgreSQL crud
                               # now AGREES on (op, key, v).
                               "--value", server.value,
                               *server.reading,
                               ]
                              # MEASURED after adding ExtractNewDocumentState: the
                              # transform flattens inserts and updates so their `_id`
                              # IS comparable, but a delete still arrives as
                              # `__deleted: true, __op: d` with no key at all. The
                              # key lives in the message KEY, which the http sink does
                              # not forward, and no transform option tried lifts it
                              # for the delete case. Excluded BY FLAG, with the reason
                              # here and in the README — an excluded op nobody wrote
                              # down is an op nobody checks.
                              + list(server.unread)
                              )
        rc = subprocess.run(argv).returncode
        # Positive control: with the probe NOT excluded the reference holds one row
        # rivet never saw, so the same comparison must DISAGREE — an oracle that
        # cannot is blind, and its AGREE above means nothing.
        if rc == 0 and not server.keeps_start:
            ex = argv.index("--exclude-table")
            ctl = subprocess.run(argv[:ex] + argv[ex + 2:], capture_output=True, text=True)
            if ctl.returncode == 0:
                print("ORACLE-BLIND: the comparison still AGREEs with the liveness probe "
                      "left in — it cannot see a one-sided row", flush=True)
                return 1
            print("control: the probe left in reads as DISAGREE — the comparison sees "
                  "one-sided rows", flush=True)
        return rc
    finally:
        if not a.keep:
            cleanup()


if __name__ == "__main__":
    sys.exit(main())
