-- description: OFFSET without LIMIT is applied once, after the shards' rows are merged
-- tags: standard sharded
-- transactional: true

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 2;

SELECT id FROM sql_regression_samples ORDER BY id DESC OFFSET 9;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 0;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 12;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 1 + 2;

SELECT id FROM sql_regression_samples ORDER BY id LIMIT 3 OFFSET 2;

SELECT id FROM sql_regression_samples ORDER BY id LIMIT ALL OFFSET 10;

SELECT value, COUNT(*) FROM sql_regression_samples GROUP BY value ORDER BY value OFFSET 1;

SELECT DISTINCT value FROM sql_regression_samples ORDER BY value OFFSET 2;
