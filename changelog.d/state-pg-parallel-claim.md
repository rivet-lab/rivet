- **With the state in PostgreSQL a `parallel: N` chunked run could go on with fewer workers.** A
  worker that asked for its next chunk at the moment another worker was asking got none and left
  the run for good, in silence: with `chunk_checkpoint: true` and `parallel: 4` one worker did
  the work of four. The rows were right, the run was slower. SQLite state was not affected.
  **Now** each worker takes the next free chunk. **What to do:** nothing.
