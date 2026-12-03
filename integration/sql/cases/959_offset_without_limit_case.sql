-- description: OFFSET without LIMIT is applied once, after the shards' rows are merged
-- tags: standard sharded
-- transactional: true
-- skip-targets: pgdog_standard_binary

-- The statement cache is keyed by query text alone, so a plan cached by the
-- unsharded database would be reused by the sharded one. Skipped until the
-- cache key includes the database.

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 2;

SELECT id FROM sql_regression_samples ORDER BY id DESC OFFSET 9;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 0;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 12;

SELECT id FROM sql_regression_samples ORDER BY id OFFSET 1 + 2;

SELECT id FROM sql_regression_samples ORDER BY id LIMIT 3 OFFSET 2;

SELECT id FROM sql_regression_samples ORDER BY id LIMIT ALL OFFSET 10;

SELECT value, COUNT(*) FROM sql_regression_samples GROUP BY value ORDER BY value OFFSET 1;

SELECT DISTINCT value FROM sql_regression_samples ORDER BY value OFFSET 2;
