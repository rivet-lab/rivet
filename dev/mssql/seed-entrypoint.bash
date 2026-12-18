/opt/mssql/bin/sqlservr & server=$!
trap 'kill -TERM $server; wait $server; exit 143' TERM INT
if [ -x /opt/mssql-tools18/bin/sqlcmd ]; then tools="/opt/mssql-tools18/bin/sqlcmd -C"; else tools=/opt/mssql-tools/bin/sqlcmd; fi
sql() { $tools -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -b "$@"; }
until sql -Q 'SELECT 1' >/dev/null 2>&1; do
  kill -0 $server 2>/dev/null || exit 1
  sleep 2
done
marker=/var/opt/mssql/.rivet-seeded
if [ ! -f "$marker" ]; then
  db=master
  for seed in /docker-entrypoint-initdb.d/*.sql; do
    sql -d "$db" -i "$seed" || { kill -TERM $server; wait $server; exit 1; }
    db=rivet
  done
  touch "$marker"
fi
wait $server
