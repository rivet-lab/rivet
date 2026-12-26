- **Harness only: the 11 hand copies of `rivet_type_matrix` are retired; every stand and gate reader seeds the table from `seeds/generated/<engine>.sql`, generated from `docs/type-capability-matrix.yaml` with one column per ledger row named after its native type (ADR-0043 H12, PR B).**
  The guard now fails on any file outside `seeds/generated/` that defines the table. `make seed-db`
  and `python3 -m dev.release_oracle.typed_seed --load <engine>` load it on the stand. No product
  change. **What to do:** nothing.
