-- database gone
DROP DATABASE IF EXISTS {db} SYNC

-- database
CREATE DATABASE {db}

-- foreign table
CREATE TABLE {db}.`{t}` (id Int64, x String) ENGINE=MergeTree ORDER BY id

-- foreign row
INSERT INTO {db}.`{t}` VALUES (77,'mine')

-- drop foreign table
DROP TABLE {db}.`{t}` SYNC
