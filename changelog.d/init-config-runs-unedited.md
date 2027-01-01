- **`rivet init` could write a config whose first run was refused, and did not say so.** Three cases, on every
  source engine. (1) `init` over `localhost` (a tunnel or a port-forward) wrote no `tls:`, and a run whose URL
  named any other host stopped with `RIVET_CONFIG_SOURCE_TLS_REQUIRED`. (2) `init -o conf/rivet.yaml` with a
  relative `--source-file`, `--tls-ca`, `--gcs-credentials-file` or `--snowflake-private-key-path` wrote the path
  as typed, while a run looks for it beside the config. (3) `init --mode cdc` over a source that is not ready for
  change capture, or under a login without the right to read the change log, was silent, and every run was refused. **Now** the config says in a comment which `source.tls` a
  run against another host needs, the path is written so that the run finds the file, and `init` prints a warning
  with the text of the first refusal the run would give, asked once for all tables, so a larger schema costs the source no more questions; the same holds for a config the config rules refuse. Nothing weakens TLS, and no existing config is touched.
  **What to do:** nothing for configs that run today; for a new config, read what `init` prints.
