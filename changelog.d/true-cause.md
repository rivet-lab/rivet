- **A cut connection to the source was called a wrong password.** When SQL Server closed the login without an answer, `rivet run` and `rivet doctor` said "auth error" and sent the operator to check the login, and a cut inside the TLS handshake sent him to the certificate. **Now** a failure whose type says the connection was cut is a "connectivity error" on every engine, with advice about the host, the port and the tunnel; a refused password and an untrusted certificate keep their own advice. **What to do:** nothing.

- **A PostgreSQL export stopped by `tuning.statement_timeout_s` did not name the setting.** It ended with `RIVET_SOURCE_QUERY_FAILED` and the server's words, where MySQL, SQL Server and Oracle named the limit. **Now** it is `RIVET_SOURCE_STATEMENT_TIMEOUT` on all four, with what to change; still exit 1 and no retry. On MySQL and MariaDB the timeout is known by the server's error number only.

- **A damaged MongoDB resume token was reported as a missing replica set.** A CDC run whose checkpoint file was damaged began its message with the setup hint about replica sets and rights. **Now** the message says that the resume token in the checkpoint is damaged and how to start the stream again; `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`, exit 5, also when the token is not hex at all.

- **`rivet check` and `rivet run` gave two codes for one hidden column.** For a cursor or chunk column the login may not read, `check` said `RIVET_SOURCE_QUERY_FAILED` on MySQL and Oracle where the run said `RIVET_SOURCE_COLUMNS_UNREADABLE`. **Now** both say `RIVET_SOURCE_COLUMNS_UNREADABLE` and name the column.

- **The findings of `rivet validate` are in the code reference.** The 24 `RIVET_VERIFY_*` codes it prints had no row in `docs/reference/errors.md`. **Now** each has one, with what to do, and the text of a failed run in the run history begins with its code.

- **A missing `query_file` was reported without its name.** The run said only `No such file or directory`. **Now** the message names the export and the path; still `RIVET_CONFIG_FILE_UNREADABLE`, exit 1.

- **MySQL ERROR 1236 had one answer for three causes.** A CDC stream the server ended because another reader took its `server_id`, and a checkpoint past the end of the server's binlog, both stopped with the server's raw words. **Now** the first is `RIVET_SOURCE_CDC_PREREQUISITE`, exit 1, and names `cdc.server_id`; the second is `RIVET_SOURCE_CDC_LOG_GAP`, exit 5, as a purged binlog already was. **Behaviour change:** a scheduler that read exit 1 for a checkpoint past the end of the log now reads exit 5.
