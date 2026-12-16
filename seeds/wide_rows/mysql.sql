-- wide_rows: 200 rows of 1 MiB (id zero-padded to 8 chars + 'abcdefghijklmnopqrstuvwx', repeated 32768 times); graded by dev/release_oracle/memory_within_budget.py.
DROP TABLE IF EXISTS wide_rows;
CREATE TABLE wide_rows (id INT PRIMARY KEY, payload LONGTEXT NOT NULL);
INSERT INTO wide_rows (id, payload)
WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < 200)
SELECT n, REPEAT(CONCAT(LPAD(n, 8, '0'), 'abcdefghijklmnopqrstuvwx'), 32768) FROM seq;
