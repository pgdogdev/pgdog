DROP TABLE IF EXISTS sql_regression_customers;
CREATE TABLE sql_regression_customers (
    customer_id BIGINT NOT NULL,
    value INTEGER
);

-- Customer k has k rows, all on the shard customer k routes to.
INSERT INTO sql_regression_customers (customer_id, value) VALUES (1, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (2, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (2, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (3, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (3, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (3, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (4, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (4, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (4, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (4, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (5, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (5, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (5, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (5, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (5, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (6, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (7, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
INSERT INTO sql_regression_customers (customer_id, value) VALUES (8, 1);
