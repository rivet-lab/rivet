- **A MongoDB CDC run asked for the lowest and highest `_id` of a collection more often than it needed.** The
  stream read both when it opened, and the schema was resolved by reading them again. **Now** the first answer
  is handed on. A run over 20 collections whose `load:` block keys on `_id` sends about 106 requests to the
  server instead of 146. **What to do:** nothing.
