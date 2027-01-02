- **A run killed while it sent a large part left an unfinished multipart upload in the bucket.** No listing
  shows one, and its pieces are billed until a lifecycle rule removes them; an upload that failed was left
  the same way. **Now** a failed upload is aborted at once, and the next run of the export aborts those the
  killed run left on S3 and GCS, and no others. **What to do:** allow the run's identity to list and abort
  multipart uploads (docs/cloud-destinations.md); without that the run warns and goes on. Keep the
  lifecycle rule for exports that never run again.
