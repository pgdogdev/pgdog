DROP TABLE IF EXISTS sql_regression_samples;
CREATE TABLE sql_regression_samples (
    id BIGINT PRIMARY KEY,
    grp INTEGER,
    small SMALLINT,
    num INTEGER,
    big BIGINT
);
-- Each value is repeated under several ids, so shards share it.
INSERT INTO sql_regression_samples VALUES (1, 1, 6, 6, 6);
INSERT INTO sql_regression_samples VALUES (2, 1, 6, 6, 6);
INSERT INTO sql_regression_samples VALUES (3, 1, 3, 3, 3);
INSERT INTO sql_regression_samples VALUES (101, 1, 6, 6, 6);
INSERT INTO sql_regression_samples VALUES (102, 2, 12, 12, 12);
INSERT INTO sql_regression_samples VALUES (103, 2, 12, 12, 12);
INSERT INTO sql_regression_samples VALUES (104, 2, 10, 10, 10);
INSERT INTO sql_regression_samples VALUES (105, 2, 10, 10, 10);
INSERT INTO sql_regression_samples VALUES (4, 3, 1, 1, 1);
INSERT INTO sql_regression_samples VALUES (5, 3, NULL, NULL, NULL);
INSERT INTO sql_regression_samples VALUES (106, 4, NULL, NULL, NULL);
