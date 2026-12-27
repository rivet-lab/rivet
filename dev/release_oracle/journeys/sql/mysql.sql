-- table
CREATE TABLE {t}(id bigint primary key, customer_id int not null, name varchar(100) not null, amount decimal(12,2) not null, updated_at datetime(6) not null, note varchar(100), key(updated_at)) CHARACTER SET utf8mb4;

-- insert
SET SESSION cte_max_recursion_depth=10000000;
INSERT INTO {t} WITH RECURSIVE s(g) AS (SELECT {a} UNION ALL SELECT g+1 FROM s WHERE g<{b}) SELECT g, g%97, CONCAT('Имя '/* allow-cyrillic */,g,' ünï 雪'), (g*7%100000)/100, '2026-01-01 00:00:00.123456'+INTERVAL g SECOND, IF(g%5=0,NULL,CONCAT('n',g)) FROM s;

-- rows
SELECT CONCAT_WS('|',id,customer_id,name,amount,DATE_FORMAT(updated_at,'%Y-%m-%d %H:%i:%s.%f'),COALESCE(note,'<NULL>')) FROM {t};

-- rename
RENAME TABLE {a} TO {b};

-- analyze
ANALYZE TABLE {t};

-- drop
DROP TABLE IF EXISTS {t};

-- inexact column
CREATE TABLE {t}(id bigint primary key, v geometry, d double);
INSERT INTO {t} VALUES(1,ST_GeomFromText('POINT(1 2)'),1.5),(2,NULL,NULL);

-- wide decimal
CREATE TABLE {t}(id bigint primary key, v decimal(30,10));
INSERT INTO {t} VALUES(1,12345678901234567890.1234567891);

-- change
UPDATE {t} SET note='upd{k}', amount={k}.55 WHERE id IN (1,2);
DELETE FROM {t} WHERE id={gone};
