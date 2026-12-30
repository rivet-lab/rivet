- **An S3-compatible store inside a company could not be used by its DNS name.** Up to 0.34.0 a destination
  `endpoint:` with credentials was accepted only on this machine (`localhost`, `127.0.0.1`), and every other
  host was refused when the config was read. **Now** `destination.allow_remote_endpoint: true` allows the host
  the config names; `destination.ca_file:` trusts the private CA that signed its certificate; and an `http://`
  address on another host also needs `destination.allow_plaintext: true`. The same settings work for GCS and
  Azure. Without them nothing changes: such a config is still refused. **What to do:** nothing, or add
  `allow_remote_endpoint: true` beside the `endpoint:` of your own store.
  When such a store does not answer, `rivet doctor` now names the `endpoint:` of the config; for GCS and Azure
  it used to name the host of Google or Microsoft.
