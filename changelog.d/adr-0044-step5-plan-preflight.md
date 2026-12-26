- **The preflight pieces of the column plan move into `rivet-plan` (ADR-0044 step 5).** The export
  analysis (`chunk_sparsity_from_counts`, `overlay_measured_rows` and the verdicts they recompute)
  is `plan::analysis`, the type probe on an open source is `plan::type_probe`, and the pure helper
  `table_from_simple_query` is in `rivet-core` `sql`. **Now** the pipeline names the plan, not the
  preflight report, for these pieces; commands, stdout, stderr, log targets, exit codes, source
  statements, delivered files and the state are unchanged. **What to do:** nothing.
