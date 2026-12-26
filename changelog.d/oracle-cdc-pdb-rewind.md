- **An Oracle CDC run refuses a checkpoint from before its pluggable database was rewound.** After a
  flashback or point-in-time recovery of one pluggable database, `rivet run` exited 0 and the
  destination kept the changes the database no longer had. **Now** the checkpoint records the
  database's incarnation and the run is refused with `RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT` (exit 5).
  **What to do:** `GRANT SELECT ON v_$pdb_incarnation TO <capture user> CONTAINER = ALL`; without it
  every run and `rivet doctor` warn that a rewind cannot be seen.
