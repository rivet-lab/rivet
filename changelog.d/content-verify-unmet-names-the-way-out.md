- **Known limitation, and a clearer `RIVET_VERIFY_CONTENT_UNMET`: under `verify: content` on GCS or Azure, a part too large to
  upload in one request cannot be verified.** Such a part streams, the store lists no MD5 for it, and `rivet run --validate` /
  `rivet validate` exit 3; an incremental cursor now advances only on a passing `--validate`, so each next run exports the
  same window again. It is not refused up front. **What to do:** raise `destination.oneshot_budget_mb` (default 64) above the size of the
  parts uploading at once, or lower `max_file_size`, and run the export again; or set `verify: size`. The message now says this
  instead of suggesting `max_file_size` alone.
