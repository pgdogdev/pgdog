-- description: LIMIT and OFFSET on groups of the sharding key are applied by each shard
-- tags: standard sharded
-- transactional: true

SELECT id, COUNT(*) FROM sql_regression_samples GROUP BY id ORDER BY COUNT(*) DESC LIMIT 3;
SELECT id, COUNT(*) FROM sql_regression_samples GROUP BY id ORDER BY 2 DESC LIMIT 3 OFFSET 2;
SELECT id, COUNT(*) FROM sql_regression_samples GROUP BY id HAVING COUNT(*) > 2 ORDER BY id LIMIT 2 OFFSET 1;
