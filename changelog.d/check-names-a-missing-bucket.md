- **`rivet check` and `rivet plan` said good over a bucket or container that does not exist, and `rivet run` then
  refused it.** `rivet doctor` failed with the general `RIVET_CLI_PREFLIGHT_FAILED`. **Now** all four end with
  `RIVET_DEST_CONTAINER_NOT_FOUND` for S3, GCS and Azure, batch and CDC. A store that does not answer or refuses the
  credentials is a warning of `check` and `plan`, and their exit code stays 0, so a CI job without access to the
  bucket still passes. **What to do:** create the bucket, or correct `destination.bucket`.
