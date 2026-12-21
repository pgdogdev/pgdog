-- description: array_agg, jsonb_agg and string_agg join the shards' results
-- tags: standard sharded
-- transactional: true

SELECT grp, array_agg(name), string_agg(name, ', '), jsonb_agg(name)
FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT grp, array_agg(num), array_agg(pair) FILTER (WHERE pair IS NOT NULL), jsonb_agg(doc)
FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT array_agg(num), string_agg(name, '-'), jsonb_agg(num)
FROM sql_regression_samples WHERE grp = 1;

SELECT grp, string_agg(name, ' / ') FILTER (WHERE id > 100), array_agg(num) FILTER (WHERE id > 100)
FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT grp, string_agg(name, NULL), string_agg(name, ''::text)
FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT array_agg(name), string_agg(name, ', '), jsonb_agg(name)
FROM sql_regression_samples WHERE id < 0;

SELECT grp, jsonb_agg(jsonb_build_object('n', name, 'v', num))
FROM sql_regression_samples GROUP BY grp ORDER BY grp;

SELECT grp, count(*) FROM sql_regression_samples
GROUP BY grp HAVING string_agg(name, ',') LIKE 'ant%' ORDER BY grp;

SELECT grp FROM sql_regression_samples
GROUP BY grp HAVING string_agg(name, ', ') IS NULL ORDER BY grp;
