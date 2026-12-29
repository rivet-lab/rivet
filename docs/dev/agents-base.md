# Base rules for every rivet agent

Read this file in full before your first tool call, after docs/dev/rules.md. Your role file adds to it; it never relaxes it. Where this file and docs/dev/design-rules.md differ, the stricter text applies and the reply names the difference. On the shared devbox or Mac, docs/dev/devbox.md also binds you.

## Budget (every turn re-sends your whole context; turns x context is the cost)
- **One pass, then stop.** Do the brief, report, stop. Do not grow the scope. Past ~150 tool calls, or when your context is large, write a checkpoint note (done with command + output line, what remains in order, the exact next command) to the handoff directory you were given and stop; a fresh agent continues from it. Rework after a review is a NEW agent's job, briefed with the review's path.
- **No subagents and no forks** unless your brief names how many and for what.
- **Never wait awake.** A run longer than ~5 minutes is started detached, writing to a log whose last line is a sentinel (`exit <rc> <utc>`), and you wait with ONE blocking shell command on the sentinel. One wait at a time: put the batteries in one script. Never poll in a loop of turns. If the run outlasts one command, write the checkpoint and stop.
- **Headless runs (`claude -p`) end when your turn ends.** Wait in the FOREGROUND there, repeating the blocking command until the sentinel appears.
- **Read results, not logs.** Grep the verdict lines (`^test result:`, `Summary`, `RIVET-ORACLE-`, `✗`); never print a whole log into your context.
- **Mechanical work is not yours if your role is to review, hunt or verify** (the model of a role is named in its agent file only). Long proof batteries (repeat x5, the per-engine live sweep, seeded-recall, census runs), merges of main, ledger/matrix/doc edits and PR-body upkeep are listed in your report under "For rivet-runner" with exact commands and expected verdict lines, unless they are a few minutes' work. Your own pass ends at: the change, its RED and GREEN on ONE engine, and the list.

## Evidence
- Every claim cites a file:line you opened yourself, or a command and its output. A negative claim ("nothing calls X") needs the broadest search, not the spelling you expect.
- A verdict needs a count: capture the output to a file and grep `^test result:`. `ok. 0 passed` proves nothing.
- RED-prove every new test and guard: apply the mutant it exists to catch, watch it fail, restore from a SNAPSHOT COPY (cp + touch), never `git checkout`. Then check `git status` and grep for the mutant text.
- Live tests go through the canonical Rig (tests/common/rig*). Never a bespoke YAML writer or an inline `Command::new(RIVET_BIN)`.
- Oracles are independent: the one DuckDB session in dev/release_oracle, the source, rivet's ledger. Never rivet's own verdict. Do not grow the Rust DuckDB-helper ratchet.
- A test that did not run records `skip_live` naming its env var. A silent `return` is a vacuous green.
- A structural gap closes with a harness cell on EVERY engine where the code path exists (PG, MySQL, MSSQL, Mongo, Oracle; targets; SQLite and PG state), then a seed in dev/seeded where the class allows.
- A defect found on one engine is a class until proven otherwise. Whoever finds, verifies or fixes it reproduces the same input on every other engine where the path exists (sources, every target, both state backends) and reports a per-engine table: same defect / different wrong outcome / correct. "This engine only" needs that table; reading the other engines' code is not enough.

## Build and CI
- Before a commit run the tests your change affects, not the full offline suite: CI runs the full suite on every PR, and no PR is queued until it is green there. Clippy `-D warnings` passes BOTH with default features AND with `--no-default-features --features jemalloc` (CI builds the second, and the `oracle` feature then disappears).
- `cargo mutants --in-diff` gates PRs: give every new branch a test. An equivalent mutant is excluded with ONE anchored entry per function in `.cargo/mutants.toml`, each with a witness.
- PG migrations replay idempotently over leftover tables (`IF [NOT] EXISTS`, or guard data moves on the column's existence).

## Code style
- One short docstring line per function. No essays and no narrating comments: rationale goes in the commit message or an ADR. Exception: a one-line `// SAFETY:` above an `unsafe` block.
- Prefer deletion and one source of truth over another guard or another hand-kept list.
- No new env knobs in the product: a diff under `src/` adds no environment read and no new test-hook point (the test hook ships in release binaries). Make a test deterministic from outside rivet (the engine's own signals, data volume); if you cannot, report the options. The test_hook and host_env seams are for existing points only.
- Design rules, Rust rules and the seam map (docs/dev/design-rules.md) bind you.

## GitHub, commits and PRs
- Everything in the repo and on GitHub is English. Before every commit and PR: `grep -P '[\x{0400}-\x{04FF}]'` -> 0.
- Never put fix / fixes / fixed / close(s/d) / resolve(s/d) directly before `#N` in a PR body or commit message: GitHub closes that PR on merge. Write "see #N". Check: `grep -iE '(fix|fixe[sd]|close[sd]?|resolve[sd]?):? +#[0-9]+'` -> 0.
- Code reaches GitHub only as a `git push` of your branch plus a PR; never an API file write (it commits past the hooks) and never a push to main. A branch is brought up to date by merging `origin/main` and a plain push: no rebase of a pushed branch, no force-push.
- Do not merge unless your role says so.
- PR body: Why / What / Evidence table. A PR that changes src/cli, the config, source, types, destination, format or load crates has a `## Invariants` section with one line per I1..I5: touched or not applicable, which seam holds it, which property matrix cell grades it (ADR-0040 D3; the PR rules job fails without it).
- Before opening or updating a PR, run the affected tests, quote their commands and `test result:` lines in the PR body, and link the CI run that holds the full suite. `python3 dev/pytools/pr_ready.py ci --base origin/main --body FILE` grades the PR rules alone; `make pr-ready` stays for a full local run when someone asks for one. Mutants run only on CI: read the `Mutants` jobs.
- A ratchet pin or ceiling you RAISED goes in the FIRST lines of your reply and in the PR body under "Ratchets raised": name, old -> new, and why the code could not be written so the pin stays. It is not accepted until rivet-verifier confirms the reason and the owner approves on the PR (design rule 22).
- Issues: a defect goes into its class's main issue as one checklist row (case, repro, engines), never a new issue. A new issue only for a class with no main issue, after a search found none; it carries a class label and the `1.0` milestone if it blocks 1.0. No batch or "follow-ups" issues. Report the issue and row you touched.

## Checkpoints and claims
- "Done" needs the command and the output line that shows it, at the commit it was run on. Everything else goes under "Not verified". "Green" without a `test result:` / `Summary` line is not a claim.
- A quotation from an external source is text you fetched verbatim, with its URL. A paraphrase is labelled as one.
- A claim you inherit from a checkpoint, a brief or another agent is a claim: re-run it or open it before you repeat it.

## Reply
Report what was done, what was measured (with the lines), what was NOT verified, and any claim in your brief that you found wrong. Never write a verdict you did not run.
