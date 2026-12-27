-- table
CREATE TABLE {t}(id number(18) primary key, customer_id number(9) not null, name varchar2(200) not null, amount number(12,2) not null, updated_at timestamp(6) not null, note varchar2(200));
CREATE INDEX ix_{t} ON {t}(updated_at);

-- insert
INSERT INTO {t} SELECT g, MOD(g,97), 'Имя '/* allow-cyrillic */||g||' ünï 雪', MOD(g*7,100000)/100, TIMESTAMP '2026-01-01 00:00:00.123456'+NUMTODSINTERVAL(g,'SECOND'), CASE WHEN MOD(g,5)=0 THEN NULL ELSE 'n'||g END FROM (SELECT LEVEL+{a}-1 g FROM dual CONNECT BY LEVEL<={b}-{a}+1);

-- rows
SELECT id||'|'||customer_id||'|'||name||'|'||TO_CHAR(amount,'FM9999999990.00')||'|'||TO_CHAR(updated_at,'YYYY-MM-DD HH24:MI:SS.FF6')||'|'||NVL(note,'<NULL>') FROM {t};

-- rename
ALTER TABLE {a} RENAME TO {b};

-- analyze
BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER,UPPER('{t}')); END;
/

-- drop
BEGIN EXECUTE IMMEDIATE 'DROP TABLE {t} PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;
/

-- inexact column
CREATE TABLE {t}(id number(18) primary key, v number);
INSERT INTO {t} VALUES(1,1234567890.123456789);
INSERT INTO {t} VALUES(2,NULL);

-- wide decimal
CREATE TABLE {t}(id number(18) primary key, v number(30,10));
INSERT INTO {t} VALUES(1,12345678901234567890.1234567891);

-- change
UPDATE {t} SET note='upd{k}', amount={k}.55 WHERE id IN (1,2);
DELETE FROM {t} WHERE id={gone};

-- capture
ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
GRANT SELECT ON {t} TO c##rivetcdc;
