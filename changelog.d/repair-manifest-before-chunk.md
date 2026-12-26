- **A `rivet repair --execute` that could not update `manifest.json` could not be run again.** The chunk was marked repaired
  before the manifest was written, so after a refused write or a crash between the two `rivet reconcile` said that all
  partitions match, `rivet repair` found nothing to repair, and the manifest kept naming the old rows. **Now** the chunk is
  marked repaired only once `manifest.json` names its new parts. **What to do:** when a repair stops with
  `RIVET_DEST_MANIFEST_NOT_WRITTEN` or `RIVET_DEST_CONTROL_ARTIFACT_INVALID`, remove the cause and run it again. For a
  repair that stopped this way under an earlier release, run the export again.
