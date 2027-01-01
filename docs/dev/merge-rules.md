# Merge rules

How a PR reaches main. Design rules are in docs/dev/design-rules.md; this page is only about landing.

| # | Rule | Why |
|---|---|---|
| M1 | A PR lands through the merge queue with a squash. Never `--admin`, never a force-push, never `--no-verify` or a disabled hooks path. | The queue runs the checks on the merge result, not on the branch. |
| M2 | A PR is queued when CI is green on its current head and the claims in its body were run, with commands and result lines quoted. | Green CI on an older head proves nothing about the head that lands. |
| M3 | Mark the PR ready and add the label `ready` on its final head; the mutants shards and the Recall of what the PR touches start only then. Queue it after they are green. | Shards on every push cost runner hours for heads that never land. |
| M4 | A PR that moves code needs a green Nightly Recall on its final head, started once: `gh workflow run "Nightly Recall" --ref <branch> -f sha=<sha>`. PRs that land as one group may share one run on the top of the group. The run a PR starts by itself grades part of the seeds and does not replace it. | Recall is the only run that plants known defects against the moved code. |
| M5 | An architecture PR quotes an old-against-new run of the built binary: `make split-parity-pr` (design rule 23). | A move that changes output is a behaviour change. |
| M6 | A PR that touches load, state, CDC or a persisted format waits for the owner's review. A behaviour change is never queued without the owner, except under M6a. | These are the places where a mistake loses or duplicates delivered data. |
| M6a | A bug fix lands without the owner's review when all of these hold: it is red on the old build and green on the new one over the whole class of the bug; old against new differs only by the fix; it was checked on the stand with a load into ClickHouse; all CI is green. An open choice of behaviour still goes to the owner. | A fix proven this way carries its own review; a choice of behaviour does not. |
| M7 | A PR that accepts new debt (design rule 22) stays a draft until the owner approves it. | A ratchet that moves freely measures nothing. |
| M8 | At most 12 open PRs in one chain, and one chain per shared ledger. | Two chains that edit one ledger conflict on every merge. |
| M9 | A stacked PR gets no CI until its base is main: retarget it, then read CI. | The workflow runs for PRs against main only. |
| M10 | Done means: the full cycle with the built binary, a second oracle, RED before and GREEN after, a per-engine table, the commands quoted. What was not checked is said plainly. | "Nothing left unverified" is the bar for a tool that moves data. |

Reading CI:

- A red `Tests` or `Mutants` job whose run was cancelled by a newer push or label is not a failure; read the newest run.
- A queued run that never starts is restarted, and one that will not cancel takes `gh api -X POST repos/<owner>/<repo>/actions/runs/<id>/force-cancel`.
- A failed job gets one re-run at most. "Flake" is not a cause.
