- **`rivet state copy` could leave two states of one config that each looked right.** It copied beside a live run, whose
  last cursor then stayed in the SQLite file, and a job started later without `RIVET_STATE_URL` went on from the old
  file, exit 0. **Now** a copy beside a live run or load is refused (`RIVET_STATE_COPY_BESIDE_LIVE_RUN`, exit 2), and a
  finished copy leaves the mark `.rivet_state.db.copied` beside the file: a command that would use the file is refused
  (`RIVET_STATE_COPIED_AWAY`, exit 5) and names the PostgreSQL state. **What to do:** give every job of the config
  `RIVET_STATE_URL`. To go back to the file, unset it and delete the mark. A state copied by an older release has no
  mark, so it is not covered: copy again, or check the jobs yourself.
