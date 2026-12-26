-- table
CREATE TABLE {t}(id bigint primary key, customer_id int not null, name text not null, amount numeric(12,2) not null, updated_at timestamp(6) not null, note text);
CREATE INDEX ON {t}(updated_at);

-- insert
INSERT INTO {t} SELECT g, g%97, 'Имя '/* allow-cyrillic */||g||' ünï 雪', (g*7%100000)/100.0, timestamp '2026-01-01 00:00:00.123456'+g*interval '1 second', CASE WHEN g%5=0 THEN NULL ELSE 'n'||g END FROM generate_series({a},{b}) g;

-- rows
SELECT concat_ws('|',id,customer_id,name,amount,to_char(updated_at,'YYYY-MM-DD HH24:MI:SS.US'),coalesce(note,'<NULL>')) FROM {t};

-- rename
ALTER TABLE {a} RENAME TO {b};

-- analyze
ANALYZE {t};

-- drop
DROP TABLE IF EXISTS {t};

-- inexact column
CREATE TABLE {t}(id bigint primary key, v numeric);
INSERT INTO {t} VALUES(1,12345678901234567890.123456789),(2,NULL);

-- wide decimal
CREATE TABLE {t}(id bigint primary key, v decimal(30,10));
INSERT INTO {t} VALUES(1,12345678901234567890.1234567891);

-- change
UPDATE {t} SET note='upd{k}', amount={k}.55 WHERE id IN (1,2);
DELETE FROM {t} WHERE id={gone};

-- drop slots
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '{like}' AND NOT active;

-- state database
CREATE DATABASE {db}

-- drop state database
DROP DATABASE IF EXISTS {db} WITH (FORCE)
