-- wide_rows: 200 rows of 1 MiB (id zero-padded to 8 chars + 'abcdefghijklmnopqrstuvwx', repeated 32768 times); graded by dev/release_oracle/memory_within_budget.py.
DROP TABLE IF EXISTS wide_rows;
CREATE TABLE wide_rows (id INT PRIMARY KEY, payload TEXT NOT NULL);
INSERT INTO wide_rows (id, payload)
SELECT g, repeat(lpad(g::text, 8, '0') || 'abcdefghijklmnopqrstuvwx', 32768) FROM generate_series(1, 200) g;
ANALYZE wide_rows;
