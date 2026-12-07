- **An out-of-range size or memory budget was silently replaced by another value.** A file size
  past `u64::MAX` bytes (`"1e20GB"`, `"inf"`) was saturated to `u64::MAX`, and a
  `chunk_size_memory_mb` past `i64` bytes wrapped and silently gave 10,000-row chunks. `rivet plan`
  printed an absurd part-file count for a table whose row estimate is -1. **Now** the size and the
  budget are refused with `RIVET_CONFIG_VALUE_OUT_OF_RANGE`, and the plan reports the part count as
  unknown. **What to do:** nothing for any value that was in range.
