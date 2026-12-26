- **Behaviour change: `quality:` is graded over the whole export after a crash and under `--split`.** A run
  stopped part-way and continued (`rivet run`, `run --resume`, `apply --resume`) checked `null_ratio_max` and
  `unique_columns` only on the rows it read itself. A NULL or a repeated value in the parts of the stopped run
  ended in `quality: pass`, exit 0 and `_SUCCESS`. **Now** the continued run reads the earlier Parquet parts
  back, only the columns the rules name, and grades all rows. CSV does not tell NULL from an empty string, so a
  continued CSV run with one of these two rules ends with the new code `RIVET_RUN_QUALITY_UNVERIFIED`, as does
  a part that cannot be read. **What to do:** run the export again from the start, without `--resume`.
  `rivet apply --pool --split` graded each unit alone: a value repeated in two units and `row_count_max` passed,
  and `row_count_min` failed a good export. **Now** the last unit to finish grades the whole export. When a rule
  fails, all units are recorded failed, so `rivet load` reads none of them and `--resume` exports them again.
- **`rivet apply --pool --split --resume` runs a failed unit again when an earlier run of it had succeeded.** It
  took the older success for the unit's result, skipped it, and wrote `_SUCCESS` with exit 0.
