- **MongoDB exports spent most of their time building the JSON text of each document through two trees in memory.**
  **Now** the text is written straight from the bytes the server sent, in batch and in `mode: cdc`: a million small
  documents of a local server take about 6.3 s instead of 9.4 s, at the same peak memory. The text, its field order
  and the refusals are the same, with `json: canonical` and `verify_json` too. **What to do:** nothing.
