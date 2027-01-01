- **The part of a killed run no longer stays in a local folder that was away during the next run.** A run was
  killed after it wrote a part. The next run failed because the folder could not be written
  (`RIVET_DEST_MANIFEST_NOT_WRITTEN`), for example for a missing permission. Once the folder was
  back, the runs after it exited 0 and left the old part beside their own, so a reader of `*.parquet` saw those
  rows twice; `manifest.json` named the right parts all along. The failed run had counted as the one that
  cleaned up. **Now** only a run that succeeded counts, and every run before that looks for the part again.
  Cloud stores were not affected: there a run that cannot list the destination is refused. A part that a
  0.35.0 run left behind is removed too, if no later run into that folder has succeeded; otherwise
  `rivet validate` lists it as `untracked_object`, and it can be deleted by hand.
  Not covered: a disk that is not mounted and leaves an empty writable folder. The run into that folder
  succeeds, so it still counts.
