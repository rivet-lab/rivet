- **An integer overflow in rivet's own code passed in silence.** The release build wrapped the number, so a run
  could exit 0 with a wrong count or a wrong bound. **Now** the run fails and names the operation, for example
  `attempt to add with overflow`: exit code 6 from a worker thread, 101 from the main thread. The file being
  written is not delivered. **What to do:** run it again, and report the message.
