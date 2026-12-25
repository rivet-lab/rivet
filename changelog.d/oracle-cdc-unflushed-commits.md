- **Oracle CDC no longer skips commits whose redo was not on disk yet.** A run opened while
  sessions used `COMMIT WRITE NOWAIT` (or `COMMIT_WAIT = NOWAIT`) could pass their last commits, exit
  0 and never deliver those rows. **Now** each run waits for the log writer before it mines. **What
  to do:** nothing to configure; a stream over such a source should be re-baselined once, because
  rows skipped by an earlier version are not delivered later.
