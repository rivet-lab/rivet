- **`parallel` with `chunk_by_key` opens one source connection per worker.** It opened a new one for every key
  range, up to 16 per worker: `parallel: 4` cost PostgreSQL, MySQL, SQL Server and Oracle 66 connections in a run.
  **Now** a worker takes the next range on the connection it has, 6 connections in all: one per worker, the
  planner's and the runner's. A connection whose range failed is not used again. **What to do:** nothing.
