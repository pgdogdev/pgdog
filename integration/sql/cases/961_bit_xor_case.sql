-- description: bit_xor merges across shards, with DISTINCT values shared by shards
-- tags: standard sharded
-- transactional: true

SELECT bit_xor(small), bit_xor(num), bit_xor(big) FROM sql_regression_samples;

SELECT grp, bit_xor(num), bit_xor(big) FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT bit_xor(num) FROM sql_regression_samples WHERE id < 0;

SELECT bit_xor(num) FROM sql_regression_samples WHERE num IS NULL;

SELECT bit_xor(DISTINCT num), bit_xor(DISTINCT small), bit_xor(DISTINCT big) FROM sql_regression_samples;

SELECT grp, bit_xor(DISTINCT num) FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT bit_xor(DISTINCT id) FROM sql_regression_samples;

SELECT grp FROM sql_regression_samples GROUP BY grp HAVING bit_xor(num) > 0 ORDER BY grp;
