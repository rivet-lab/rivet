- **The files of one read were uploaded one after another.** An export that makes several files
  (`max_file_size`) waited for the store once per file. **New setting:** `upload_parallelism: 4` uploads four of them at once
  (default 1, at most 16); they are recorded in the same order as before. **What to do:** nothing, or set it where a run
  spends its time uploading. Every upload on its way holds memory: in one measured run four added about 20 MB and sixteen about 50 MB.
