- **`rivet load` loaded a file that was changed in the bucket after its run.** The load checked only that
  the files of a run were there, so an altered value reached the warehouse with exit 0, although
  `rivet validate` named the file. **Now** the load compares the size and the MD5 the bucket lists with the
  run's manifest and stops before the first write with `RIVET_LOAD_RUN_NOT_LOADABLE`, exit 5. No file is
  read for it. A file too large for one upload request has no MD5 in the bucket's list, and a local
  directory lists none: there only a changed size is seen. **What to do:** nothing.
