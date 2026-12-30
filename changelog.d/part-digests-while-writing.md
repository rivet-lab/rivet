- **A finished file is no longer read again to compute its checksums.** rivet wrote a part to the
  temporary directory and then read all of it back for the fingerprint and MD5 of the manifest,
  about a fifth of the time of a big CSV export. **Now** both are taken while the part is
  written, and the values are the same. An upload check now also catches a temporary file that
  changed on disk between writing and sending. **What to do:** nothing.
