-- description: LIMIT and OFFSET on groups of the sharding key are applied by each shard
-- tags: standard sharded
-- transactional: true

SELECT customer_id, COUNT(*) FROM sql_regression_customers GROUP BY customer_id ORDER BY COUNT(*) DESC LIMIT 3;
SELECT customer_id, COUNT(*) FROM sql_regression_customers GROUP BY customer_id ORDER BY 2 DESC LIMIT 3 OFFSET 2;
SELECT customer_id, COUNT(*) FROM sql_regression_customers GROUP BY customer_id HAVING COUNT(*) > 2 ORDER BY customer_id LIMIT 2 OFFSET 1;
