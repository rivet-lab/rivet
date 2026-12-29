- **A CSV part could lose its last rows when the temporary disk filled up.** The last bytes of a
  part were written while its file was being closed, where a full disk went unnoticed: the part
  reached the destination cut, and its manifest named every row. **Now** the export stops with
  `RIVET_RUN_PART_NOT_WRITTEN` and delivers no such part. Parquet was not affected. **What to
  do:** nothing; a CSV part written while the disk was full holds fewer lines than its manifest
  says, and exporting it again repairs it.
