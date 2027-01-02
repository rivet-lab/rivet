- **The docs and the help of `reconcile` and `repair` said things the binary does not do.** Some example
  configs were refused (`format:` was missing), and the help named `mode: chunked` although an export with
  `chunk_by_key` is refused. **Now** every whole config on a user page is loaded by a test, and the help says
  `mode: chunked` without `chunk_by_key`. **What to do:** nothing.
