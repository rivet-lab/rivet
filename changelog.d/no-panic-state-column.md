### Fixed

- A state database column that holds another type than rivet stores there (edited by hand, or damaged) stops the command with `RIVET_STATE_BACKEND_FAILED` and the column's name, on SQLite and PostgreSQL. It crashed with exit 101 before.
