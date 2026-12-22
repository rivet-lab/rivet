# The shared devbox and Mac

Read with docs/dev/agents-base.md when you work on a shared machine that holds the live stand. A cloud session skips this file.

## Workspace
- Work in your own git worktree, never in the main checkout:
  `cd the main rivet checkout && /usr/bin/git fetch -q origin && /usr/bin/git worktree add -q -b <branch> .claude/worktrees/<dir> origin/main && cd .claude/worktrees/<dir> && uv sync --frozen -q`
- Use your own `CARGO_TARGET_DIR=<worktree>/target`. Never share a target dir: mutants built against a shared one report `Fresh` and their verdicts are fiction.
- BigQuery/GCS live cells run where host ADC is valid. Export `BIGQUERY_TEST_PROJECT=rivet-data-tool RIVET_TEST_GCS_BUCKET=rivet_data_test BIGQUERY_TEST_LOCATION=US` (values from dev/stand/registry.yaml) for every live run. "BigQuery not verified, env unset" is not an acceptable report line. Use only `rivet_tmp_*` datasets you create and drop; `rivet_e2e` is the one permanent dataset.
- Live tests stage into the directory the running `rivet-duckdb`/`rivet-clickhouse` containers mount at /work (resolved via `docker container inspect`). Never `compose up` the oracles from your worktree. `docker compose` helpers need `COMPOSE_PROJECT_NAME=rivet`.
- Scratchpad: your session's scratchpad directory. Prefix every file with your agent tag. Never overwrite another agent's file.

## Tools that lie (the `rtk` wrappers on PATH)
- Use `/usr/bin/git`, `/usr/bin/grep`, `$HOME/.cargo/bin/cargo`, `/usr/bin/make`, `/bin/ps`. The wrapped forms print false "0 matches", summarize test output, and truncate logs at 1 MB.

## GitHub
- GitHub goes through the `github` MCP server (tools `mcp__github__*`, `owner: rivet-lab`, `repo: rivet`), not `gh`. If the server is not connected, say so in the report and stop the GitHub step.

## The shared machine
- A timed release gate may be running. Before your FIRST cargo, make, test or docker command, run:
  `until ! /bin/ps -axo command | /usr/bin/grep -E "[d]ev\.release_oracle( |$)" | /usr/bin/grep -qv -- "--self-test"; do sleep 60; done`
  Never kill it. A sub-module run (`-m dev.release_oracle.state_lib`) or a `--self-test` is not a gate.
- Never `pkill` or `killall` by pattern. Stop only the PIDs you started.
- Never touch the shared stand state DB `postgresql://…:5433/rivet_state`, schema `public`. Create your own scratch database, point RIVET_TEST_STATE_URL / RIVET_GATE_STATE_URL at it, and drop it when done.
- Run live test modules one at a time and through the live-run slot wrapper (`dev/pytools/live_slot.py`, the Makefile `LIVE` targets); do not bypass it. A timeout under load average > 30 is not a product failure: re-run it alone before concluding anything.
