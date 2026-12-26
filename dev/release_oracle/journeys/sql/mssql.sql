-- table
CREATE TABLE {t}(id bigint primary key, customer_id int not null, name nvarchar(100) not null, amount decimal(12,2) not null, updated_at datetime2(6) not null, note nvarchar(100));
CREATE INDEX ix_{t} ON {t}(updated_at);

-- insert
WITH s AS (SELECT TOP ({b}-{a}+1) ROW_NUMBER() OVER (ORDER BY (SELECT 1))+{a}-1 AS g FROM sys.all_columns x CROSS JOIN sys.all_columns y) INSERT INTO {t} SELECT g, g%97, CONCAT(N'Имя '/* allow-cyrillic */,g,N' ünï 雪'), CAST((g*7%100000) AS decimal(12,2))/100, DATEADD(second,g,CAST('2026-01-01 00:00:00.123456' AS datetime2(6))), CASE WHEN g%5=0 THEN NULL ELSE CONCAT(N'n',g) END FROM s;

-- rows
SELECT CONCAT(id,'|',customer_id,'|',name,'|',amount,'|',CONVERT(varchar(26),updated_at,121),'|',COALESCE(note,N'<NULL>')) FROM {t};

-- rename
EXEC sp_rename '{a}','{b}';

-- drop
DROP TABLE IF EXISTS {t};

-- inexact column
CREATE TABLE {t}(id bigint primary key, v sql_variant);
INSERT INTO {t} VALUES(1,CAST(1 AS int)),(2,NULL);

-- wide decimal
CREATE TABLE {t}(id bigint primary key, v decimal(30,10));
INSERT INTO {t} VALUES(1,12345678901234567890.1234567891);

-- change
UPDATE {t} SET note='upd{k}', amount={k}.55 WHERE id IN (1,2);
DELETE FROM {t} WHERE id={gone};

-- end capture
IF EXISTS(SELECT 1 FROM sys.tables WHERE name='{t}' AND is_tracked_by_cdc=1) EXEC sys.sp_cdc_disable_table @source_schema=N'dbo',@source_name=N'{t}',@capture_instance=N'all';

-- capture
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name=N'rivet')=0 EXEC sys.sp_cdc_enable_db;
IF OBJECT_ID('dbo.{marker}') IS NULL CREATE TABLE dbo.{marker}(id bigint identity primary key, note int);
IF OBJECT_ID('cdc.dbo_{marker}_CT') IS NULL EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'{marker}',@role_name=NULL,@supports_net_changes=0;
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'{t}',@role_name=NULL,@supports_net_changes=0;

-- mark
INSERT INTO dbo.{marker}(note) VALUES (1); SELECT CAST(SCOPE_IDENTITY() AS bigint);

-- captured
SELECT COUNT(*) FROM cdc.dbo_{marker}_CT WHERE id={mark};
