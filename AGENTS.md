# Agent rules

- The rules for this repo are in docs/dev/design-rules.md: design rules, Rust rules and the seam map. Read it before writing, planning or reviewing code.
- docs/dev/agents-base.md: base rules for every agent. docs/dev/process-rules.md: process rules learned from defects; read before fixing a defect, writing a guard or reviewing. .claude/agents/: the agent definitions.
- Comments: one short docstring line per function; no prose comments. A one-line `// SAFETY:` comment above an `unsafe` block is allowed.
- Everything in the repo, commits and PRs is English.
- No attribution trailers and no "Generated with" lines in commits or PR bodies.
