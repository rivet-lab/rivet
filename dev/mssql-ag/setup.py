#!/usr/bin/env python3
"""Build the read-scale availability group mssql-ag-primary -> mssql-ag-secondary (idempotent).

`RIVET_AG_PROJECT` names the compose project (default `rivet`), `RIVET_AG_SEED` the seed file (default seeds/mssql.sql).
"""

import argparse
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROJECT = os.environ.get("RIVET_AG_PROJECT") or "rivet"
PRIMARY = f"{PROJECT}-mssql-ag-primary-1"
SECONDARY = f"{PROJECT}-mssql-ag-secondary-1"
PAIRS = ((PRIMARY, "mssql-ag-primary", "mssql-ag-secondary"), (SECONDARY, "mssql-ag-secondary", "mssql-ag-primary"))
SEED = os.environ.get("RIVET_AG_SEED") or str(ROOT / "seeds" / "mssql.sql")
PASSWORD = "Rivet_Passw0rd!"
SQLCMD = ("/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa", "-P", PASSWORD, "-C", "-b")


def docker(*args: str) -> None:
    """Run one docker command, its output in ours; a failure ends the script with its exit code."""
    code = subprocess.run(["docker", *args]).returncode
    if code:
        sys.exit(code)


def on_each(containers: tuple[str, ...], *args: str) -> None:
    """Run one command in each container."""
    for container in containers:
        docker("exec", container, *args)


def sql(container: str, statement: str) -> None:
    """Run `statement` on the container's server as sa."""
    docker("exec", container, *SQLCMD, "-Q", statement)


def sql_file(container: str, source: str, name: str) -> None:
    """Copy `source` into the container and run it in `master`."""
    docker("cp", source, f"{container}:/tmp/{name}")
    docker("exec", container, *SQLCMD, "-d", "master", "-i", f"/tmp/{name}")


def tried(container: str, statement: str) -> str | None:
    """None when the server took `statement`, else what it said."""
    p = subprocess.run(["docker", "exec", container, *SQLCMD, "-Q", statement], capture_output=True, text=True, errors="replace")
    return None if p.returncode == 0 else p.stdout + p.stderr


def until(container: str, statement: str, tries: int) -> str | None:
    """Try `statement` every two seconds: None once the server took it, else what it said last."""
    said = None
    for _ in range(tries):
        said = tried(container, statement)
        if said is None:
            return None
        time.sleep(2)
    return said


def certificates() -> None:
    """Each node gets its own certificate, and the other node's with a login that owns it."""
    for c, name, _ in PAIRS:
        until(c, "SELECT 1", 90)
        cert = name.replace("-", "_")
        sql(c, f"""IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##') CREATE MASTER KEY ENCRYPTION BY PASSWORD = '{PASSWORD}';
            IF NOT EXISTS (SELECT 1 FROM sys.certificates WHERE name = '{cert}_cert') CREATE CERTIFICATE {cert}_cert WITH SUBJECT = '{name}';""")
        docker("exec", c, "rm", "-f", f"/tmp/{name}.cer", f"/tmp/{name}.pvk")
        sql(c, f"BACKUP CERTIFICATE {cert}_cert TO FILE = '/tmp/{name}.cer' WITH PRIVATE KEY (FILE = '/tmp/{name}.pvk', ENCRYPTION BY PASSWORD = '{PASSWORD}');")
    with tempfile.TemporaryDirectory() as tmp:
        for c, name, _ in PAIRS:
            for kind in ("cer", "pvk"):
                docker("cp", f"{c}:/tmp/{name}.{kind}", f"{tmp}/{name}.{kind}")
        for c, _, other in PAIRS:
            for kind in ("cer", "pvk"):
                docker("cp", f"{tmp}/{other}.{kind}", f"{c}:/tmp/{other}.{kind}")
            docker("exec", "-u", "0", c, "chown", "mssql", f"/tmp/{other}.cer", f"/tmp/{other}.pvk")
            u = other.replace("-", "_")
            sql(c, f"""IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = '{u}_login') CREATE LOGIN {u}_login WITH PASSWORD = '{PASSWORD}';
            IF NOT EXISTS (SELECT 1 FROM master.sys.database_principals WHERE name = '{u}_user') CREATE USER {u}_user FOR LOGIN {u}_login;
            IF NOT EXISTS (SELECT 1 FROM sys.certificates WHERE name = '{u}_cert') CREATE CERTIFICATE {u}_cert AUTHORIZATION {u}_user FROM FILE = '/tmp/{other}.cer' WITH PRIVATE KEY (FILE = '/tmp/{other}.pvk', DECRYPTION BY PASSWORD = '{PASSWORD}');""")


def group() -> None:
    """The mirroring endpoints, the group on the primary and the secondary joined to it."""
    for c, name, other in PAIRS:
        sql(c, f"""IF NOT EXISTS (SELECT 1 FROM sys.endpoints WHERE name = 'hadr_endpoint')
              CREATE ENDPOINT hadr_endpoint STATE = STARTED AS TCP (LISTENER_PORT = 5022)
              FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE {name.replace("-", "_")}_cert, ENCRYPTION = REQUIRED ALGORITHM AES);
            GRANT CONNECT ON ENDPOINT::hadr_endpoint TO {other.replace("-", "_")}_login;""")
    replicas = ", ".join(
        f"N'{name}' WITH (ENDPOINT_URL = N'tcp://{name}:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, "
        "FAILOVER_MODE = MANUAL, SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = ALL))"
        for _, name, _ in PAIRS
    )
    sql(PRIMARY, f"IF NOT EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = 'ag1') CREATE AVAILABILITY GROUP ag1 WITH (CLUSTER_TYPE = NONE) FOR REPLICA ON {replicas};")
    join = """IF NOT EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = 'ag1') ALTER AVAILABILITY GROUP ag1 JOIN WITH (CLUSTER_TYPE = NONE);
            ALTER AVAILABILITY GROUP ag1 GRANT CREATE ANY DATABASE;"""
    if said := until(SECONDARY, join, 30):
        sys.exit(f"the secondary never joined ag1: {said}")


def database(marker: str) -> None:
    """The `rivet` database: seeded once on the primary, in the group, captured, and readable on the secondary."""
    sql_file(PRIMARY, str(ROOT / "dev" / "mssql" / "stand-init.sql"), "stand-init.sql")
    if subprocess.run(["docker", "exec", PRIMARY, "test", "-f", marker]).returncode:
        sql_file(PRIMARY, SEED, "seed.sql")
    sql(PRIMARY, """ALTER DATABASE rivet SET RECOVERY FULL; BACKUP DATABASE rivet TO DISK = N'/var/opt/mssql/data/rivet.bak' WITH INIT;
          IF NOT EXISTS (SELECT 1 FROM sys.dm_hadr_database_replica_states s JOIN sys.databases d ON d.database_id = s.database_id WHERE d.name = 'rivet')
            ALTER AVAILABILITY GROUP ag1 ADD DATABASE rivet;""")
    sql(PRIMARY, "USE rivet; IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'rivet') = 0 EXEC sys.sp_cdc_enable_db;")
    readable = "SET NOCOUNT ON; IF DB_ID('rivet') IS NULL OR DATABASEPROPERTYEX('rivet','Updateability') IS NULL RAISERROR('wait',16,1);"
    if until(SECONDARY, readable, 60):
        sys.exit("rivet never reached the secondary")
    print("availability group ag1 ready: rivet readable on mssql-ag-secondary", flush=True)


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    certificates()
    group()
    database("/var/opt/mssql/.rivet-seeded")
    on_each((PRIMARY, SECONDARY), "touch", "/var/opt/mssql/.rivet-seeded")
