- **A database password that holds `${...}` was corrupted.** A `password:` or `url:` written with a
  `${VAR}` placeholder was substituted twice, so a `${...}` inside the password itself was replaced as
  well: the run stopped with `RIVET_CONFIG_SECRET_UNSET`, or the server refused the login. **Now** the
  config is substituted once and the password is used as it is. **What to do:** nothing, unless the
  variable of an inline `url: ${VAR}` holds placeholders of its own: name it with `url_env: VAR`, which
  still substitutes them.
