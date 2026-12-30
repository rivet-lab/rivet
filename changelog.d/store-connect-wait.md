- **A store name with a silent address no longer costs 30 seconds per connection.** When the name of an object store
  had several addresses and one of them did not answer, every new connection could wait 30 s for it before it tried
  the next. **Now** a connection to S3, GCS or Azure is given up after 10 s, shared by the addresses of the name: with
  two addresses the live one is reached after 5 s. When the only address is silent, `rivet run` fails after about 9
  minutes instead of 25. **What to do:** nothing.
