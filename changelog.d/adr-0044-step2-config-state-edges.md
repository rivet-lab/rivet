- **The connection dial moves below the state store (ADR-0044 step 2).** The TLS gate, the
  connector and the PostgreSQL client that the source and the state store share move from
  `connect` to `config::dial`, so the coming `rivet-state` crate can dial its PostgreSQL backend
  without the source crate above it; commands, stdout, stderr, log targets, exit codes and the
  state are unchanged.
