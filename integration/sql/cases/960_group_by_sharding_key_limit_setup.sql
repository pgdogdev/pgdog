DROP TABLE IF EXISTS sql_regression_samples;
CREATE TABLE sql_regression_samples (
    id BIGINT NOT NULL,
    value INTEGER
);

-- Id k has k rows, all on the shard id k routes to. The table is named in the
-- config: one matched by its column alone is sharded only if PgDog loaded it
-- at startup.
INSERT INTO sql_regression_samples (id, value) VALUES (1, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (2, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (2, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (3, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (3, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (3, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (4, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (4, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (4, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (4, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (5, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (5, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (5, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (5, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (5, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (6, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (7, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
INSERT INTO sql_regression_samples (id, value) VALUES (8, 1);
