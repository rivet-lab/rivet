- **Every SQL Server CDC export opened up to eight source connections in its first run and three in
  each run after it.** A capture instance holds one table, so 150 tables opened 1,200 connections and
  then 450. **Now** the CDC exports of a run ask and read over the connections the run keeps: the same
  150 tables open 2 in every run, and send 6,624 requests instead of 13,501 in the first run and
  4,069 instead of 5,850 later. With `--parallel-exports` 40 tables open 34 instead of 322 and 122.
  On the other engines a CDC export hands on its metadata connection only. **What to do:** nothing.
