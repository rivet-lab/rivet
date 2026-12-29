# Agent rules

- Always read docs/dev/rules.md: one page, the rules a reader must hold and the rules the code holds.
- Before writing code: find your concern in the Seam map of docs/dev/design-rules.md, and open the full text of a rule there when you apply it. Agents also read docs/dev/agents-base.md.
- Before fixing a defect, writing a guard or reviewing: docs/dev/process-rules.md. On the shared devbox or Mac: docs/dev/devbox.md.
- Before queueing or merging a PR: docs/dev/merge-rules.md.
- Open when needed: docs/dev/rule-tooling.md (what a failed lint or pr-ready row means), docs/dev/process-rules-history.md (the defect behind a process rule), .claude/agents/ (the agent definitions).
- Comments: one short docstring line per function; no prose comments. A one-line `// SAFETY:` comment above an `unsafe` block is allowed. A docstring that clap or JsonSchema prints (`--help`, `rivet schema config`) is product text and keeps its length.
- Everything in the repo, commits and PRs is English.
