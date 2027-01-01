- **`rivet validate` was green while delivered rows were gone.** It looked at the last run only. An `incremental`,
  `keyset_incremental` or MongoDB `resume: true` export whose earlier run had lost a file, or had a damaged one, and a
  CDC export that had lost a whole run of changes or its baseline passed with exit 0 and `PASSED`. **Now** `validate`
  answers for every recorded run whose files still have to be at the destination, batch and CDC: a gone part is
  `RIVET_VERIFY_PART_MISSING`, a changed one `RIVET_VERIFY_PART_CHECKSUM_MISMATCH`, runs gone with their manifests
  `RIVET_VERIFY_DELIVERY_ABSENT` with their number, parts and rows, all exit 3. Files `rivet load` has loaded are not
  missed, also when `cleanup_source: true` removed them. Under a failure `validate` prints `way back:`, the command that
  returns the rows of this export (`way_back` in the JSON report); the old advice to run the export again left the rows
  missing. Where the destination is written with `{date}`, the folders of earlier days are verified too. A state of an
  older release is read without upgrading it. **What to do:** nothing, or follow the `way back` line.
- **WARNING, a changed behaviour: `rivet validate` can turn red after the upgrade where nothing broke that day.** It
  does so where your own job or a lifecycle rule of the bucket removes delivered files that `rivet load` has not loaded
  (an `incremental` or CDC export), where the manifest copies (`manifest-<run_id>.json`) were removed and the parts were
  not, and, with exit 1, where the state database of a cursor or CDC export cannot be
  opened (a read-only file or directory included). **What to do:** if the files are taken away on purpose, do not follow
  the `way back` line, it would deliver their rows a second time: validate with `--depth light`, or one run with
  `--prefix`. `--depth full` (the default) reads the contents of an earlier file only where the store says it changed
  after its run, so a destination of 1,000 runs takes about 0.1 seconds longer on a local disk.
- **`rivet validate` called a delivery lost after `rivet load` with `cleanup_source: true`.** A batch export whose files
  the load had just removed failed with `RIVET_VERIFY_DELIVERY_ABSENT`, exit 3. **Now** a loaded delivery is not missed.
  **What to do:** nothing.
- **`rivet validate` stayed red on a split export after a whole run had replaced it.** A unit of `apply --pool --split`
  that had lost a file kept failing `validate` although a later plain `rivet run` delivered every row, and a unit gone
  with its manifest passed. **Now** the units count until the whole export runs again, and a gone one is exit 3.
  **What to do:** nothing.
