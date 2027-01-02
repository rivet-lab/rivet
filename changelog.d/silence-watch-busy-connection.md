- **A run on Oracle or MySQL that read for longer than 30 seconds logged in to the server again, though its connection was busy.**
  rivet asks a source over a second connection after 30 seconds of silence, and an answer that came and was read within a
  tenth of a second was taken for silence. **Now** rivet asks the system how much the connection has received, on Linux and
  macOS, so only a connection that hears nothing for 30 seconds is asked about. **What to do:** nothing.
