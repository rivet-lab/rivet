- **An Oracle table with a JSON, CLOB, BLOB, object or VECTOR column was read sixteen rows a
  request, and any other table five hundred.** A million rows with a JSON column took more than
  62,000 requests, so a source 20 ms away reached the 300-second statement limit (0.34.0 does this
  too). **Now** every Oracle table is read `batch_size` rows a request, and rivet takes the rows in
  while the answer is still arriving, so long values do not raise its memory. **What to do:**
  nothing.
