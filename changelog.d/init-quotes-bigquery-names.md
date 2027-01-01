- **`rivet init` wrote a BigQuery project or dataset that looks like a number or a boolean without
  quotes.** In the drafted `load:` block a name such as `2024` or `true` stood bare, which other
  YAML readers take for a number or a boolean. rivet itself always read it as the name. **Now**
  such a name is written in quotes. **What to do:** nothing, an existing config loads as before.
