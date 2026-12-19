"""Entrypoint of the seeded SQL Server images: start sqlservr, load the seed files once, write the seeded marker, stay up."""

import glob
import os
import signal
import subprocess
import sys
import time

MARKER = "/var/opt/mssql/.rivet-seeded"
SEEDS = "/docker-entrypoint-initdb.d/*.sql"
TOOLS18 = "/opt/mssql-tools18/bin/sqlcmd"


def sqlcmd(*args):
    """Run sqlcmd against the local server as sa and return the finished process."""
    tool = [TOOLS18, "-C"] if os.access(TOOLS18, os.X_OK) else ["/opt/mssql-tools/bin/sqlcmd"]
    return subprocess.run([*tool, "-S", "localhost", "-U", "sa", "-P", os.environ["MSSQL_SA_PASSWORD"], "-b", *args])


def stop(server, code):
    """Stop the server, wait for it and exit with `code`."""
    server.terminate()
    server.wait()
    sys.exit(code)


def main():
    """Start the server, wait until it answers, load the seed files once and wait for the server."""
    server = subprocess.Popen(["/opt/mssql/bin/sqlservr"])
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop(server, 143))
    while sqlcmd("-Q", "SELECT 1", "-o", os.devnull).returncode != 0:
        if server.poll() is not None:
            sys.exit(1)
        time.sleep(2)
    if not os.path.exists(MARKER):
        database = "master"
        for seed in sorted(glob.glob(SEEDS)):
            if sqlcmd("-d", database, "-i", seed).returncode != 0:
                stop(server, 1)
            database = "rivet"
        open(MARKER, "w").close()
    sys.exit(server.wait())


if __name__ == "__main__":
    main()
