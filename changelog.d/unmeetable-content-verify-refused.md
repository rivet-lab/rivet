- **Behaviour change: `verify: content` on a local or S3 destination is now refused before the work instead of failing after it.**
  Neither listing carries a part MD5, so validating the parts of such an export could never pass.
  Changed stops, all with `RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE` and exit 1: `rivet run
  --validate` / `--reconcile` stops before anything is extracted (and before a CDC stream with a
  pending first snapshot anchors); it used to extract, write the parts and exit 3. `rivet validate`
  (`--depth sample` or `full`) stops before verifying any export of the config selected; it used to
  exit 3. Two cases that used to pass are refused too: `run --validate` over an export that delivered
  no part, and `rivet validate` over a prefix nothing was ever delivered to. `rivet check` now warns
  about such an export. A run without `--validate` / `--reconcile`, `--resume`, `rivet validate
  --depth light` and GCS / Azure / stdout destinations are unchanged. **What to do:** set `verify:
  size` on the export, or drop `--validate` / `--reconcile`; `rivet validate --export <name>`
  validates the other exports of the config.
