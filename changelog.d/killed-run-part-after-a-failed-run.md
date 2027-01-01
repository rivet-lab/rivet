- **The parts of an unfinished run no longer stay in a local folder that was away for a while.** Two cases left
  them beside every later delivery, so a reader of `*.parquet` saw those rows twice; `manifest.json` named the
  right parts all along, and the runs exited 0. (1) A run was killed after it wrote a part, and the next run
  failed because the folder could not be written (`RIVET_DEST_MANIFEST_NOT_WRITTEN`), for example for a missing
  permission: that failed run had counted as the one that cleaned up. (2) A run failed by itself before it could
  write its manifest, because the folder went away during the run, or because it had taken over a killed run
  (MongoDB with `resume` and `parallel`): the parts of a run that recorded its own failure were not looked for.
  **Now** only a run that succeeded counts as the one that cleaned up, and until then every run looks for the
  parts of the killed and the failed runs before it. A part that a manifest names is never removed.
  Cloud stores were not affected by the first case: there a run that cannot list the destination is refused. A part
  that a 0.35.0 run left behind is removed too, if no later run into that folder has succeeded; otherwise
  `rivet validate` lists it as `untracked_object`, and it can be deleted by hand.
  Not covered: a disk that is not mounted and leaves an empty writable folder. The run into that folder
  succeeds, so it still counts.
