- **`rivet check`, `rivet doctor` and other commands on MongoDB could end before the driver had closed its change
  stream: the cursor stayed open at the server until its idle timeout, and now and then a panic of the driver was
  printed (the exit code stayed right).** **Now** a session waits for its cursors to close, at most 2 seconds.
