- **The files of a stopped run stayed for good when something else closed its record.** Behaviour change. The
  next `full`, `incremental` or `chunked` run removes the unpublished part files a dead run left, but it only
  looked at runs still recorded as `running`. A `time_window` or `cdc` run, a run into another destination and
  `rivet state finish-run` close that record without removing files, so no later run looked again: after a killed
  full run, a `time_window` run and a full run, 40 rows of the killed run stayed that no manifest names. `rivet
  load` was right (it reads the manifests), a reader of the whole folder counted them twice. **Now** the next
  run that removes such files, into the same destination, also removes those. The rule for what may be removed
  is unchanged: a part that a published manifest names stays. **What to do:** nothing. Files left before the
  upgrade are removed only when no `full`, `incremental` or `chunked` run has run there since.
