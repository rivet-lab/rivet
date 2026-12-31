- **A connection URL with an upper-case scheme failed with a wrong cause.** `POSTGRESQL://`,
  `SQLSERVER://` and `MONGODB://` passed the config check, and then the driver called the URL
  malformed. **Now** the scheme is read in any letter case on every engine, in the config and in
  `--source`, `--source-env` and `--source-file`. **What to do:** nothing.
- **Parameters of a `sqlserver://` URL were sent as part of the database name.** With
  `/app?trustServerCertificate=true` the login failed on a database named `app?trustServerCertificate=true`.
  **Now** the URL is refused with `RIVET_CONFIG_SOURCE_URL_INVALID` before the server is asked, and the
  message names the parameter. **What to do:** remove the parameters and set TLS with `source.tls:`; write
  a `?` in the database's own name as `%3F`.
- **A raw `/`, `?` or `#` in the password of a URL was refused with a wrong cause.** The server was read from
  the wrong part of the URL, so a login to the same machine was told to set up TLS, and SQL Server said
  `missing user@host`. **Now** the refusal is `RIVET_CONFIG_SOURCE_URL_INVALID` and says how to write
  these characters. **What to do:** write `/` as `%2F`, `?` as `%3F` and `#` as `%23`.
