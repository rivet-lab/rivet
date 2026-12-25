- **An Oracle UPDATE that changes nothing no longer stops the stream.** Oracle writes no row id
  into the redo of an UPDATE that sets a trailing NULL column to NULL and changes no other value.
  Every run then stopped with `RIVET_SOURCE_CDC_UNDECODABLE` ("no row id") until the stream was
  re-baselined. **Now** such a change is delivered as an ordinary update: it moves no key, so
  the row id is not needed. A missing row id on a change that did alter the row is still refused.
