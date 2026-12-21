-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st2>, no sharding key value anywhere in the INSERT statement
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT id, user_id, id FROM suborders
-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st2>, source rows are on other shards than their destination
-- route select: 0,1
-- route insert: 1
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT id, user_id + 2, NULL FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT .. RETURNING ..
-- route select: 0,1 
-- route insert: 0,1
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT id, id + 1, NULL FROM suborders RETURNING *

-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st1>
-- verify: SELECT * FROM subusers ORDER BY id
-- route select: 0,1
-- route insert: 0,1
-- name: subusers_test
INSERT INTO subusers (id, username) SELECT id * 10, username FROM subusers

-- case
-- name: current
-- what: INSERT INTO <st1> SELECT .. WHERE <col> IN (<sq> WHERE <x> = $1), <x> is <col>
-- $1 = VIP
-- route select: 0,1
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT id, user_id, id FROM suborders WHERE user_id IN (SELECT id FROM subusers WHERE status = $1::text)

-- case
-- name: current2
-- what: INSERT INTO <st1> SELECT .. WHERE <col> IN (<sq> WHERE <x> = $1), <x> is <key>
-- $1 = 1
-- route select: 0
-- route select: 0
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT id, user_id, id FROM suborders WHERE user_id IN (SELECT id FROM subusers WHERE id = $1)

-- case
-- what: INSERT INTO <st1> SELECT DISTINCT .. FROM <st2>
-- route select: 0,1
-- route insert: 0,1
-- verify: SELECT * FROM substates ORDER BY state
INSERT INTO substates (state, shipping) SELECT DISTINCT status, 'distinct' FROM subusers WHERE status IS NOT NULL

-- case
-- what: INSERT INTO <st1> SELECT .. ON CONFLICT DO NOTHING
-- route select: 0,1
-- route insert: 0,1
-- verify: SELECT * FROM subusers ORDER BY id
INSERT INTO subusers (id, username, status) SELECT id * 4, 'conflict', state FROM suborders ON CONFLICT DO NOTHING

-- case
-- what: INSERT INTO <st1> SELECT .. ON CONFLICT DO UPDATE SET <col> = EXCLUDED.<col>
-- route select: 0,1
-- route insert: 0,1
-- verify: SELECT * FROM subusers ORDER BY id
INSERT INTO subusers (id, username, status) SELECT id * 4, 'conflict', state FROM suborders ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status

-- case
-- what: INSERT INTO <st1> SELECT count(<col>) FROM <st2>
-- route select: 0,1
-- route insert: 1
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT count(*), count(*) FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT sum(<col>) FROM <st2>
-- route select: 0,1
-- route insert: 1
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT sum(id), sum(user_id) FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT min(<col>) FROM <st2>
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT min(id), min(user_id) FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT max(<col>) FROM <st2>
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT max(id), max(user_id) FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT avg(<col>) FROM <st2>
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT avg(id), max(user_id) FROM suborders

-- case
-- what: INSERT INTO <st1> SELECT .. FROM generate_series(..)
-- route select: any
-- route insert: 0,1
-- verify: SELECT * FROM subusers ORDER BY id
INSERT INTO subusers(id) SELECT id FROM generate_series(10, 1000) as id

-- case
-- what: INSERT INTO <st1> SELECT .. FROM unnest($1, ..)
-- $1 = {10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36}
-- route insert: 0,1
-- verify: SELECT * FROM subusers ORDER BY id
INSERT INTO subusers(id) SELECT id FROM UNNEST($1::int[]) as id

-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st2> ORDER BY .. LIMIT <n>
-- route select: 0,1
-- route insert: 0,1
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT id, id FROM subusers ORDER BY id DESC LIMIT 3

-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st2> JOIN .. ON ..
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id) SELECT suborders.id, suborders.user_id, suborders.id FROM suborders JOIN subusers ON suborders.user_id = subusers.id

-- case
-- what: INSERT INTO .. SELECT .. JOIN on suborders.id = subusers.id (the sharding key of suborders is user_id, not id)
-- route select: 0,1
-- sql: SELECT u.id FROM subusers u
-- route select: 0,1
-- sql: SELECT o.id, u.id FROM suborders o JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) u(id) ON o.id = u.id
-- route insert: 0,1
-- sql: INSERT INTO subpackages (id, user_id) SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8) u(c1, c2)
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id) SELECT o.id, u.id FROM suborders o JOIN subusers u ON o.id = u.id

-- case
-- what: WITH a AS (..), b AS (SELECT .. FROM a) INSERT .. FROM a JOIN b .., one CTE over another
-- route select: 0,1
-- route select: any
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
WITH a AS (SELECT id, user_id FROM suborders), b AS (SELECT id FROM a WHERE user_id = 1) INSERT INTO subpackages (id, user_id, order_id) SELECT a.id, a.user_id, a.id FROM a JOIN b ON a.id = b.id

-- case
-- what: WITH a AS (..), b AS (SELECT .. FROM a) INSERT .. FROM a JOIN b .., same CTE referenced more than once
-- route select: 0,1
-- route select: any
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
WITH a AS (SELECT id, user_id FROM suborders) INSERT INTO subpackages (id, user_id, order_id) SELECT x.id, x.user_id, x.id FROM a x JOIN a y ON x.id = y.id

-- case
-- what: INSERT INTO <st1> (<some cols with no pk col>) SELECT <constant> FROM generate_series(..)
-- route select: any
-- sql: SELECT 'username' FROM generate_series(6, 96)
-- route insert: 0,1
-- sql: INSERT INTO subusers (username, id) SELECT 'username', u.c1 FROM unnest($1::pg_catalog._int8) u(c1)
-- verify: SELECT * FROM subusers ORDER BY id
-- custom_postgres_validation: INSERT INTO subusers(username, id) SELECT 'username', id FROM generate_series(6, 96) AS id
-- exclude_col: id 
INSERT INTO subusers(username) SELECT 'username' FROM generate_series(6, 96)

-- case
-- what: INSERT INTO <st1> (<some cols with no pk col>) SELECT <expression> FROM generate_series(..)
-- route select: any
-- sql: SELECT 'username' || i AS username FROM generate_series(6, 96) i
-- route insert: 0,1
-- sql: INSERT INTO subusers (username, id) SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._text, $2::pg_catalog._int8) u(c1, c2)
-- verify: SELECT * FROM subusers ORDER BY id
-- custom_postgres_validation: INSERT INTO subusers(username, id) SELECT 'username' || id AS username, id FROM generate_series(6, 96) AS id
-- exclude_col: id
INSERT INTO subusers(username) SELECT 'username' || i AS username FROM generate_series(6, 96) AS i

-- case
-- what: insert select + primary key re-write where primary key isn't the sharding key
-- route select: any
-- sql: SELECT i % 2 + 1 FROM generate_series(1, 50) i
-- route insert: 0
-- sql: INSERT INTO subpackages (user_id, id) SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int4, $2::pg_catalog._int8) u(c1, c2)
-- verify: SELECT * FROM subpackages ORDER BY id
-- verify: SELECT count(*) FROM subpackages WHERE user_id = 1
-- custom_postgres_validation: INSERT INTO subpackages (user_id, id) SELECT i % 2 + 1, i FROM generate_series(1, 50) AS i
-- unique_col: id
-- exclude_col: id
INSERT INTO subpackages (user_id) SELECT i % 2 + 1 FROM generate_series(1, 50) AS i
 
-- case
-- what: INSERT INTO <st1> (<some cols with no pk col>) SELECT <constant>, <col> FROM <st2>
--       This tests that INSERT .. SELECT .. (subquery) works with primary key rewrite for both const + col
--       Uses a sharded table.
-- route select: 0,1
-- sql: SELECT '2026-01-01', id FROM subusers
-- route insert: 0,1
-- sql: INSERT INTO subpackages (shipped_at, user_id, id) SELECT '2026-01-01', u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8) u(c1, c2)
-- verify: SELECT * FROM subpackages ORDER BY user_id
-- custom_postgres_validation: INSERT INTO subpackages (shipped_at, user_id, id) SELECT '2026-01-01', id, id FROM subusers
-- unique_col: id
-- exclude_col: id
INSERT INTO subpackages (shipped_at, user_id) SELECT '2026-01-01', id FROM subusers


-- case
-- what: INSERT INTO <st1> (<some cols with no pk col>) SELECT .. FROM <st2> WHERE <col> IN (<sq>)
--       Same as above (insert select + pk) but now testing the id generation + WHERE IN
--       I'd argue that this case really won't matter; we generate the pk amount based on the amount of DataRows
--       from the inner fetch; should be trivial.. but good in case of potential regressions 
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT user_id, id FROM suborders WHERE user_id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))
-- route insert: 0
-- sql: INSERT INTO subpackages (user_id, order_id, id) SELECT u.c1, u.c2, u.c3 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $3::pg_catalog._int8) u(c1, c2, c3)
-- verify: SELECT * FROM subpackages ORDER BY order_id
-- custom_postgres_validation: INSERT INTO subpackages (user_id, order_id, id) SELECT user_id, id, id FROM suborders WHERE user_id IN (SELECT id FROM subusers WHERE status = 'VIP')
-- unique_col: id
-- exclude_col: id
INSERT INTO subpackages (user_id, order_id) SELECT user_id, id FROM suborders WHERE user_id IN (SELECT id FROM subusers WHERE status = 'VIP')

-- case
-- what: INSERT INTO <st1> (<cols without pk>) SELECT .. RETURNING *
--       Specifically testing for the [RETURNING *] clause to ensure that the new IDs are returned
--       correctly for the insert select + pk combo
-- route select: any
-- sql: SELECT 'returning' FROM generate_series(6, 96)
-- route insert: 0,1
-- sql: INSERT INTO subusers (username, id) SELECT 'returning', u.c1 FROM unnest($1::pg_catalog._int8) u(c1) RETURNING *
-- verify: SELECT * FROM subusers ORDER BY id
-- verify: SELECT count(*) FROM subusers WHERE id IN (SELECT id FROM subusers WHERE username = 'returning')
-- custom_postgres_validation: INSERT INTO subusers (username, id) SELECT 'returning', id FROM generate_series(6, 96) AS id RETURNING *
-- unique_col: id
-- exclude_col: id
INSERT INTO subusers (username) SELECT 'returning' FROM generate_series(6, 96) RETURNING *

-- case
-- what: INSERT INTO <st1> (<cols without pk>) SELECT <col>, $1 FROM <st2>
--       Testing what happens when we put a bind parameter next to a column when
--       we mix insert select + pk
-- $1 = 2026-01-01
-- route select: 0,1
-- sql: SELECT id, $1::timestamptz FROM subusers
-- route insert: 0,1
-- sql: INSERT INTO subpackages (user_id, shipped_at, id) SELECT u.c1, u.c2, u.c3 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._timestamptz, $3::pg_catalog._int8) u(c1, c2, c3)
-- verify: SELECT * FROM subpackages ORDER BY user_id
-- custom_postgres_validation: INSERT INTO subpackages (user_id, shipped_at, id) SELECT id, $1::timestamptz, id FROM subusers
-- exclude_col: id
-- unique_col: id
INSERT INTO subpackages (user_id, shipped_at) SELECT id, $1::timestamptz FROM subusers

-- case
-- what: INSERT INTO <st1> (<cols without pk>) SELECT .. FROM <st2>, no rows returned from the SELECT
--       testing for CommandComplete tag accuracy w/ ins select + pk (w/ no rows)
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'none'
-- route insert: any
-- sql: INSERT INTO subpackages (user_id, id) SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8) u(c1, c2)
-- verify: SELECT * FROM subpackages ORDER BY id
-- custom_postgres_validation: INSERT INTO subpackages (user_id, id) SELECT id, id FROM subusers WHERE status = 'none'
-- exclude_col: id
INSERT INTO subpackages (user_id) SELECT id FROM subusers WHERE status = 'none'

-- case
-- what: INSERT INTO <st1> SELECT .. FROM <st1>, <st1> configured by db-wide sharding column only (not explicit table name in sharded_tables config)
-- $1 = 2
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subposts ORDER BY id
INSERT INTO subposts (id, account_id, reblog_of_id) SELECT id + 100, $1::bigint, id FROM subposts

-- case
-- what: INSERT INTO <st1> SELECT .. with 10 or more bind parameters 
-- $1 = 2
-- $2 = 1
-- $3 = boost
-- $4 = 1
-- $5 = 2
-- $6 = 3
-- $7 = 4
-- $8 = 5
-- $9 = 6
-- $10 = 7
-- route select: 0,1
-- sql: SELECT id + 1000, $1::bigint, $2::bigint, $3::text FROM subposts WHERE id IN ($4, $5, $6, $7, $8, $9, $10)
-- route insert: 0
-- sql: INSERT INTO subposts (id, account_id, reblog_of_id, text) SELECT u.c1, u.c2, u.c3, u.c4 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $3::pg_catalog._int8, $4::pg_catalog._text) u(c1, c2, c3, c4)
-- verify: SELECT * FROM subposts ORDER BY id

INSERT INTO subposts (id, account_id, reblog_of_id, text) SELECT id + 1000, $1::bigint, $2::bigint, $3::text FROM subposts WHERE id IN ($4, $5, $6, $7, $8, $9, $10)

-- case
-- what: INSERT INTO <st1> SELECT $1, .. FROM <st2> (with uncast bind parameters)
--       This is the statement that Mastodon sends for boosts (Status::SafeReblogInsert)
--       Postgres is able to infer the type of each parameter based on the associated column that the parameter 'goes into', e.g., $3 is a timestamptz as it fills the shipped_at column which is of the tiemstamptz type.
--       When the (cross-shard bc of INSERT) SELECT is separately fetched by us, it doesn't know the columns for the INSERT query so we have to lookup those types nd cast them.
-- $1 = 100
-- $2 = 2
-- $3 = 2026-01-01
-- $4 = 1
-- route select: 0,1
-- route insert: 0
-- verify: SELECT * FROM subpackages ORDER BY id
INSERT INTO subpackages (id, user_id, order_id, shipped_at) SELECT $1, $2, id, $3 FROM suborders WHERE id = $4
