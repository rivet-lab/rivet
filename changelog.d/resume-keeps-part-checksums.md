- **A run continued after a crash records the checksum of every part.** With `chunk_checkpoint: true` (range
  chunks and keyset) and for MongoDB with `resume: true`, the parts written before the crash were declared in
  `manifest.json` with an empty `content_md5` and `content_fingerprint`, so `rivet validate` checked them by
  size only and failed under `verify: content` with `RIVET_VERIFY_CONTENT_UNMET`. **Now** rivet keeps the
  checksums of each part it writes in the state database and the continued run declares them, on every
  destination. The state schema goes to v41: the first run of this release adds two columns and leaves a copy
  beside the state, and the previous release refuses the upgraded state until that copy is put back. **What
  to do:** nothing; a part an older release wrote before the upgrade stays without a checksum.
