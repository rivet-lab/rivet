- **A run on Oracle or MySQL that took longer than 30 seconds logged in to the server again, though its connection was busy.**
  rivet asks a source over a second connection after 30 seconds of silence, and took two things for silence: an answer that
  came and was read within a tenth of a second, and a connection nobody waited on while rivet itself was at work. **Now**
  only a connection rivet waits on, and that hears nothing for 30 seconds, is asked about. On macOS the first is fixed;
  there a connection is still asked about while rivet is at work for longer than 30 seconds. **What to do:** nothing.
