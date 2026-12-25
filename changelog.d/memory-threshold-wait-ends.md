- **A parallel chunked export could wait for ever for memory.** With `memory_threshold_mb` below what the
  process itself needs, a `mode: chunked` export with `parallel` above 1 and no `chunk_checkpoint` never
  started a chunk: it waited for memory to fall while nothing was running that could free any. **Now** it
  holds a chunk back only while another of its chunks is running; otherwise it pauses for 2 s, prints a
  warning and starts the chunk, as the other chunked runs do. **What to do:** nothing.
