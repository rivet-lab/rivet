- **Garbled change data ended a PostgreSQL or Oracle CDC run without a code.** A `pgoutput` message or array that claimed
  more items than it held made rivet ask for gigabytes of memory and abort; a mined Oracle number or time zone offset
  far outside what Oracle stores overflowed. A healthy server sends no such data: random bytes found it, not a run. **Now**
  the run stops with `RIVET_INTERNAL_SOURCE_INVARIANT` or `RIVET_SOURCE_CDC_CELL_UNSUPPORTED`. **What to do:** nothing.
