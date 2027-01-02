- **`rivet load` refused a ClickHouse table it had made itself.** When the first load of a table ran while
  the run it read was still ending, the next load stopped with `RIVET_LOAD_TARGET_NOT_RIVETS`. **Now** the
  table is known as rivet's from that first load. **What to do:** load again; a table with rows that
  rivet 0.35 left in this state is taken back without dropping it.
