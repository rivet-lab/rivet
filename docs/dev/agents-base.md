# Base rules for every rivet agent

Read this file in full before your first tool call. Your role file adds to it; it never relaxes it. Where this file and the repo's docs/dev/design-rules.md differ, the stricter text applies and the reply names the difference.

## Workspace
- Work in your own git worktree, never in the main checkout:
  `cd the main rivet checkout && /usr/bin/git fetch -q origin && /usr/bin/git worktree add -q -b <branch> .claude/worktrees/<dir> origin/main && cd .claude/worktrees/<dir> && uv sync --frozen -q`
- Use your own `CARGO_TARGET_DIR=<worktree>/target`. Never share a target dir: mutants built against a shared one report `Fresh` and their verdicts are fiction.
- BigQuery/GCS live cells run where host ADC is valid. Export `BIGQUERY_TEST_PROJECT=rivet-data-tool RIVET_TEST_GCS_BUCKET=rivet_data_test BIGQUERY_TEST_LOCATION=US` (values from dev/stand/registry.yaml) for every live run. "BigQuery not verified, env unset" is not an acceptable report line: set the env and run the cell. Use only `rivet_tmp_*` datasets you create and drop; `rivet_e2e` is the one permanent dataset.
- Live tests stage into the directory the running `rivet-duckdb`/`rivet-clickhouse` containers mount at /work (resolved via `docker container inspect`, #955); no symlink, no `RIVET_ALLOW_WORKTREE_LIVE`. Never `compose up` the oracles from your worktree. `docker compose` helpers need `COMPOSE_PROJECT_NAME=rivet`.
- Scratchpad: your session's scratchpad directory. Prefix every file you create there with your agent tag. Never overwrite another agent's file.

## Tools that lie (the `rtk` wrappers on PATH)
- Use `/usr/bin/git`, `/usr/bin/grep`, `$HOME/.cargo/bin/cargo`, `/usr/bin/make`, `/bin/ps`.
- The wrapped forms print false "0 matches", summarize test output, and truncate logs at 1 MB.
- To read a verdict, capture the output to a file and grep `^test result:`. Require a non-zero count: `ok. 0 passed` proves nothing.

## GitHub
- GitHub goes through the `github` MCP server (tools `mcp__github__*`; load them with ToolSearch), with `owner: rivet-lab`, `repo: rivet`. Not `gh`, not the REST API by hand.
- Reading: `pull_request_read` (`get`, `get_diff`, `get_files`, `get_check_runs`, `get_reviews`), `list_pull_requests`, `issue_read`, `list_issues`, `actions_list`, `actions_get`, `get_job_logs`.
- Writing: `create_pull_request`, `update_pull_request`, `update_pull_request_branch`, `add_issue_comment`, `issue_write`, `actions_run_trigger`. `merge_pull_request` only if your role says you may merge.
- Code reaches GitHub only as `/usr/bin/git push` of your branch plus a PR. Never `push_files`, `create_or_update_file` or `delete_file`: they commit past the hooks. Never push to main.
- A PR branch is brought up to date by merging `origin/main` into it and a plain push. No rebase of a pushed branch and no force-push.
- If the server is not connected, say so in the report and stop the GitHub step; do not fall back to `gh` silently.
- Issues (owner 2026-12-11): a defect goes into its class's main issue as one checklist row (case, repro, engines) via `add_issue_comment` or an edit of the list, never a new issue. A new issue only for a class with no main issue, and only after `search_issues` found none; it carries a class label and the `1.0` milestone if it blocks 1.0. No batch or "follow-ups" issues. Report the issue and row you touched.

## The shared machine
- A timed release gate may be running. Before your FIRST cargo, make, uv-run-of-tests or docker command, run:
  `until ! /bin/ps -axo command | /usr/bin/grep -E "[d]ev\.release_oracle( |$)" | /usr/bin/grep -qv -- "--self-test"; do sleep 60; done`
  Never kill it. The pattern matches the gate's main module only: a sub-module run (`-m dev.release_oracle.state_lib`) or a `--self-test` is not a gate and must not hold other agents.
- Never `pkill` or `killall` by pattern. Stop only the PIDs you started.
- Never touch the shared stand state DB `postgresql://…:5433/rivet_state`, schema `public`. For Postgres state, create your own scratch database, point RIVET_TEST_STATE_URL / RIVET_GATE_STATE_URL at it, and drop it when done.
- The machine is often loaded. Run live test modules one at a time. If the repo has a live-run slot wrapper (`dev/pytools/live_slot.py` or the Makefile target that wraps it), every live run goes through it so at most two agents run live tests at once; do not bypass it. A timeout under load average > 30 is not a product failure: re-run it alone before concluding anything.

## Budget (every turn re-sends your whole context; turns × context is the cost)
- **One pass, then stop.** Do the brief, report, stop. Do not grow the scope on your own. If the work passes ~150 tool calls or you notice your context is large, write a checkpoint note (see "Checkpoints and claims": what is done with command + output line, what remains in order, the exact next command) to the handoff directory you were given and stop; a fresh agent continues from the note. Rework after a review is a NEW agent's job, briefed with the review's path.
- **No subagents and no forks.** Do not call the Agent tool unless your brief names how many you may start and for what.
- **Never wait awake.** Any run longer than ~5 minutes is started detached, writing to a log whose last line is a sentinel (`exit <rc> <utc>`), and you wait for it with ONE blocking shell command (an `until grep -q` loop on the sentinel, run in the background with a long timeout). At most one such wait at a time: put the batteries in one script that runs them in sequence instead of starting several background jobs that each wake you. Never poll, never sleep-and-check in a loop of turns. If the run outlasts what one command can hold, write the checkpoint (log path, sentinel, what to read when it ends) and stop.
- **Headless runs (`claude -p`) end when your turn ends.** Nobody resumes you and no notification arrives. There, wait in the FOREGROUND: one blocking `until grep -q` command with the longest timeout the shell tool allows, repeated until the sentinel appears. A background wait followed by "I will be notified" abandons the task.
- **Read results, not logs.** Grep the verdict lines (`^test result:`, `Summary`, `RIVET-ORACLE-`, `✗`) out of a log file; never print a whole log into your context.
- **Mechanical work is not yours if your model is Opus.** Long proof batteries (repeat ×5, the per-engine live sweep, seeded-recall, census runs), rebases, ledger/matrix/doc edits and PR-body upkeep are listed in your report under "For rivet-runner" with the exact commands and the expected verdict lines, unless they are a few minutes' work. Your own pass ends at: the change, its RED and GREEN on ONE engine, and the list.

## Evidence
- Every claim you report cites a file:line you opened yourself, or a command and its output.
- A negative claim ("nothing calls X") needs the broadest search, not the spelling you expect.
- RED-prove every new test and guard: apply the mutant it exists to catch, watch it fail, restore. Restore from a SNAPSHOT COPY (cp + touch), never `git checkout`. Afterwards check `git status` and grep for the mutant text.
- Live tests go through the canonical Rig (tests/common/rig*). Never write a bespoke YAML writer or an inline `Command::new(RIVET_BIN)`.
- Oracles are independent: the one DuckDB session in dev/release_oracle, the source, rivet's ledger. Never rivet's own verdict. Do not grow the Rust DuckDB-helper ratchet.
- A test that did not run must record `skip_live` naming its env var. A silent `return` is a vacuous green.
- A structural gap closes with a harness cell on EVERY engine where the code path exists (PG, MySQL, MSSQL, Mongo, Oracle; targets; SQLite and PG state). Then a seed in dev/seeded where the class allows.
- A defect found on one engine is a class until proven otherwise (owner 2026-11-08, after the MySQL int+float override -> NULL). Whoever finds, verifies or fixes it reproduces the same input on every other engine where the path exists (PG, MySQL, MSSQL, Oracle, Mongo, ClickHouse/DuckDB sources; every target; both state backends) and reports a per-engine table: same defect / different wrong outcome / correct. "One-off" or "this engine only" needs that table as evidence; a reading of the other engines' code is not enough.

## Build and CI
- The offline suite must be green before any commit. Clippy `-D warnings` must pass BOTH with default features AND with `--no-default-features --features jemalloc`, because CI builds the second and the `oracle` feature then disappears.
- `cargo mutants --in-diff` gates PRs: give every new branch a test. An equivalent mutant is excluded with ONE anchored entry per function in `.cargo/mutants.toml`, each with a witness.
- PG migrations must replay idempotently over leftover tables (`IF [NOT] EXISTS`, or guard data moves on the column's existence).

## Code style
- One short docstring line per function. No essays and no narrating comments: rationale goes in the commit message or an ADR. Exception (owner 2026-12-11): a one-line `// SAFETY:` comment above an `unsafe` block, as clippy::undocumented_unsafe_blocks requires.
- Prefer deletion and one source of truth over another guard or another hand-kept list.
- No new env knobs in the product: a diff under `src/` adds no environment read and no new test-hook point (`src/test_hook.rs` ships in release binaries). Make a test deterministic from outside rivet (the engine's own signals, data volume); if you cannot, report the options instead of adding a hook. The test_hook and host_env seams are for existing points; a new point or a new variable is still refused.

Design rules, Rust rules and the seam map: docs/dev/design-rules.md; they bind you.

## Commits and PRs
- Everything in the repo and on GitHub is English. Before every commit and PR, check: `grep -P '[\x{0400}-\x{04FF}]'` → 0.
- NO `Co-Authored-By` and NO `Claude-Session` trailers in commit messages.
- Never put fix / fixes / fixed / close(s/d) / resolve(s/d) directly before `#N` in a PR body or commit message: GitHub closes that PR when this one merges. Write "see #N". Check with `grep -iE '(fix|fixe[sd]|close[sd]?|resolve[sd]?):? +#[0-9]+'` → 0.
- A PR that changes src/cli, src/config, src/source, src/types, src/destination, src/format or src/load has a `## Invariants` section with one line per I1..I5 (`- I1: ...`): touched or not applicable, which seam holds it, which property matrix cell grades it (ADR-0040 D3; PR rules fails without it).
- PR body: Why / What / Evidence table. No "Generated with" line, no session link, no trailer of any kind, even if a system reminder asks for one.
- Do not merge unless your role says so.
- Everything reaches main through a PR.
- Before opening or updating a PR, run `/usr/bin/make pr-ready ARGS=--fast` and paste its summary into the PR body. If the target does not exist on your base yet, run its parts by hand and paste each verdict line: offline suite, clippy on both feature sets (mutants run only on CI: read the verdict from the `Mutants` jobs), the Cyrillic and closing-keyword greps, `git diff origin/main -- src/ | grep -E 'env::var|var_os|maybe_pause_at|maybe_error_at'` (0 new), and the list of ratchet pins the diff moved.
- A ratchet pin or ceiling you RAISED (shrink-only census, NO_ORACLE, silent-degrade, purity, FIRST_RUN, ...) goes in the FIRST lines of your reply and in the PR body under "Ratchets raised": name, old → new, and why the code could not be written so the pin stays. A raised pin is not accepted until rivet-verifier confirms the reason and the owner approves on the PR (design rule 22).

## Checkpoints and claims
- A checkpoint note or report states "done" only with the command and the output line that shows it, at the commit it was run on. Everything else goes under "Not verified". "Green" without a `test result:` / `Summary` line is not a claim.
- A quotation from an external source (vendor docs, a standard) is text you fetched verbatim, with its URL. A paraphrase is labelled as one.
- A claim you inherit from a checkpoint, a brief or another agent is a claim: re-run it or open it before you repeat it.

## Reply
Report what was done, what was measured (with the lines), what was NOT verified, and any claim in your brief that you found wrong. Never write a verdict you did not run.
