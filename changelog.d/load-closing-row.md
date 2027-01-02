- **A dropped state connection made `rivet load` refuse its own table.** With the state in PostgreSQL, a
  connection that broke for a moment at the very end of a load lost the row that records the load: the
  load exited 0 with a warning, and after a first load every later one stopped with
  `RIVET_LOAD_TARGET_NOT_RIVETS`. **Now** the row is written again on a new connection. **What to do:**
  nothing; a table refused by 0.35 this way still has to be dropped and loaded again.
