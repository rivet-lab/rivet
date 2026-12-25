- **`rivet validate` said `PASSED` and did not say that it had compared nothing for some parts.** A manifest of an
  older version can hold parts without a fingerprint. **Now** `--depth full` prints a warning,
  `RIVET_VERIFY_CHECKSUM_NOT_RECORDED`, with the number of such parts, in text and in JSON. The verdict and the exit
  code do not change. **What to do:** nothing.
