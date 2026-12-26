-- wide_rows: 200 rows of 1 MiB (id zero-padded to 8 chars + 'abcdefghijklmnopqrstuvwx', repeated 32768 times); graded by dev/release_oracle/memory_within_budget.py.
DROP TABLE IF EXISTS dbo.wide_rows;
CREATE TABLE dbo.wide_rows (id INT PRIMARY KEY, payload VARCHAR(MAX) NOT NULL);
INSERT INTO dbo.wide_rows (id, payload) SELECT TOP (200) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), '' FROM sys.all_objects a CROSS JOIN sys.all_objects b;
UPDATE dbo.wide_rows SET payload = REPLICATE(CAST(RIGHT('00000000' + CAST(id AS VARCHAR(8)), 8) + 'abcdefghijklmnopqrstuvwx' AS VARCHAR(MAX)), 32768);
