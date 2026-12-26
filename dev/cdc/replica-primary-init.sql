-- The replica streams the primary's binlog as 'repl' (REPLICATION SLAVE).
CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED WITH mysql_native_password BY 'repl';
GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%';
-- rivet reads the primary's binlog after a failover.
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rivet'@'%';
FLUSH PRIVILEGES;
