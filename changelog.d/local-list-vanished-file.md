- **A run no longer refuses because another run removed a file from the same local directory.** Two runs
  that write into one local directory, such as the parts of one export under `apply --pool --split`, could
  stop with `RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE` and exit 1 after a crash: one removed what its crashed
  run had left while the other was reading the directory. No row was lost or repeated. **Now** a file that
  is gone by the time it is looked at is passed over, and every other error of the directory still stops the
  run; two runs that clear the same staging files at once no longer warn that a file could not be removed.
  S3, GCS and Azure were not affected. **What to do:** nothing.
