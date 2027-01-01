- **The parts of an unfinished run no longer stay beside later deliveries after a storage outage.** Two cases left
  them there for good, so a reader of `*.parquet` saw those rows twice; `manifest.json` named the right parts all
  along, and the later runs exited 0. (1) A run was killed after it wrote a part, and the next run failed because
  the local folder could not be written (`RIVET_DEST_MANIFEST_NOT_WRITTEN`), for example for a missing permission:
  that failed run had counted as the one that cleaned up. (2) The storage went away in the middle of a run, a local
  folder, GCS, S3 or Azure alike, so the run failed and could not write its manifest; or a run that had taken over
  a killed one failed (MongoDB with `resume` and `parallel`): the parts of a run that recorded its own failure were
  not looked for. **Now** only a run that succeeded counts as the one that cleaned up, and until then every run
  looks for the parts of the killed and the failed runs before it. A part that a manifest names is never removed:
  a failed run that could still write its manifest (status `failed`) keeps its parts as before, and the next run
  names them in one warning. A part that an earlier release left behind is removed too, if the run that wrote it
  was a 0.35.0 run and no later run into that place has succeeded; otherwise `rivet validate` lists it as
  `untracked_object`, and it can be deleted by hand.
  Not covered: a disk that is not mounted and leaves an empty writable folder. The run into that folder
  succeeds, so it still counts.
