- **A run no longer waits without end for a source or a store that stopped answering.** After the login no
  wait had a limit: when the server froze, or a firewall dropped the connection without a word, a run on
  PostgreSQL or MySQL, or one writing to S3, GCS or Azure, waited until somebody stopped it, and one on SQL
  Server or Oracle until `statement_timeout_s`. **Now** a connection that has been silent for 30 seconds makes
  rivet ask the server over a second one: a login for a source, a request without a signature for a store. Any
  answer, a refusal too, means it is alive, and rivet waits on: a long query is not cut. When two such
  questions in a row stay unanswered, the run ends the wait and retries under `max_retries`: after about a
  minute when the address is gone, about three when the server is frozen. A request to a store is tried again
  as before, so a run into a frozen store ends after about 14 minutes. Idle connections to a source send
  keepalive probes every 30 seconds, so that a firewall keeps them open. A server under a long silent query
  sees one more login after 30 seconds, then after 60, and later one every 5 minutes. **What to do:** nothing.
