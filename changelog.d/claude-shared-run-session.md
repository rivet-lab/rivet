- **Every export of a run opened two source connections of its own and asked the server the same
  questions again.** 150 small tables read in turn opened 300 connections (900 on MongoDB) and sent
  4,145 to 10,331 requests. **Now** the exports of a run hand their connections on: the same 150
  tables open 2 (6 on MongoDB) and send 1,818 to 4,929 requests. This holds for `rivet run`,
  `--parallel-exports`, `rivet apply`, `--pool`, and for the baselines of a CDC export with
  `initial: snapshot`. A connection is closed as soon as no export waits for it. On PostgreSQL 12 to
  14 each export still opens its own. **What to do:** nothing.
