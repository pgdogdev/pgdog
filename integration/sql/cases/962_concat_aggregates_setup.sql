DROP TABLE IF EXISTS sql_regression_samples;
CREATE TABLE sql_regression_samples (
    id BIGINT PRIMARY KEY,
    grp INTEGER,
    name TEXT,
    num INTEGER,
    pair INTEGER[],
    doc JSONB
);
-- Every group repeats one value, under ids spread across shards, so the
-- shards' results join to the same text in any order.
INSERT INTO sql_regression_samples VALUES (1, 1, 'ant', 7, '{1,2}', '{"k": [1, "a"]}');
INSERT INTO sql_regression_samples VALUES (2, 1, 'ant', 7, '{1,2}', '{"k": [1, "a"]}');
INSERT INTO sql_regression_samples VALUES (101, 1, 'ant', 7, '{1,2}', '{"k": [1, "a"]}');
INSERT INTO sql_regression_samples VALUES (102, 1, 'ant', 7, '{1,2}', '{"k": [1, "a"]}');
INSERT INTO sql_regression_samples VALUES (3, 2, 'bee, "x"', 8, '{3,NULL}', '"s"');
INSERT INTO sql_regression_samples VALUES (103, 2, 'bee, "x"', 8, '{3,NULL}', '"s"');
INSERT INTO sql_regression_samples VALUES (104, 2, 'bee, "x"', 8, '{3,NULL}', '"s"');
INSERT INTO sql_regression_samples VALUES (4, 3, NULL, NULL, NULL, NULL);
INSERT INTO sql_regression_samples VALUES (5, 3, NULL, NULL, NULL, NULL);
INSERT INTO sql_regression_samples VALUES (105, 3, NULL, NULL, NULL, NULL);
