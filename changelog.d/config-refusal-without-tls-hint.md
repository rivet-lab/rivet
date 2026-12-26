- **A refused `tls:` option is no longer introduced as a TLS handshake failure.** `rivet run` with
  `tls.ca_file` on an Oracle source printed "TLS handshake failed" before the refusal, though it had
  not connected. **Now** only the refusal is printed, with the same code. **What to do:** nothing.
