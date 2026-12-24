- **MySQL CDC delivered the text of a column in a character set other than UTF-8 as its raw bytes.** A
  `latin1`, `cp1251`, `gbk`, `sjis`, `utf16` or any other such column streamed `é` as the text `\xe9`, at
  exit 0 and with no override, while the snapshot and the batch export delivered `é`. **Now** the stream
  delivers the same UTF-8 text, by the server's own conversion. A run that meets such a column opens one
  more connection and reads the characters of each set once. **What to do:** re-baseline a stream that
  captures such a column; its `__changes` rows written before this version keep the raw bytes.
- **MySQL CDC delivered bytes that are not UTF-8 in a column declared `text` as the text of their hex
  (`\xdeadbeef`), where the batch export refuses them.** **Now** the stream refuses them too, with
  `RIVET_SOURCE_VALUE_UNREPRESENTABLE` (exit 5). **What to do:** declare the column `binary`.
