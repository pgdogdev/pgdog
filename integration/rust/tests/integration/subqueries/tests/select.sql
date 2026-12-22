-- case
-- <key> IN (<sq>) where <sq> selects a **non-key** column of another sharded table
-- route select: 0,1
-- route select: 0,1
SELECT * FROM subusers WHERE id IN (
    SELECT id FROM suborders
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (<sq>), neither side has a key
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) ORDER BY id
SELECT * FROM suborders WHERE id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
) ORDER BY id;

-- case
-- what: SELECT .. FROM <st1> WHERE <col> IN (<sq> WHERE <key> = <k1>)
-- route select: 1
-- route select: 0,1
SELECT * FROM subusers WHERE status IN (
    SELECT status FROM subusers WHERE id = 3
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (<sq> WHERE <key> = $1)
-- route select: 1
-- route select: 0,1
-- $1 = 3
SELECT * FROM subusers WHERE status IN (
    SELECT status FROM subusers WHERE id = $1
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (<sq> WHERE <col> = $1)
-- route select: 0,1
-- route select: 0,1
-- $1 = 'VIP'
SELECT * FROM suborders WHERE id IN (
    SELECT id FROM subusers WHERE status = $1
) ORDER BY id;

-- case
-- what: .. WHERE NOT EXISTS (<sq>)
-- route select: 1
-- sql: SELECT 1 FROM subusers WHERE id = 3
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE NOT true ORDER BY id
SELECT * FROM suborders WHERE NOT EXISTS (
    SELECT 1 FROM subusers WHERE id = 3
) ORDER BY id;

-- case
-- what: .. WHERE <col> NOT IN (<sq>), <sq> result with NULLs
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE state NOT IN (
    SELECT status FROM subusers
) ORDER BY id;

-- case
-- what: .. WHERE <col> NOT IN (<sq>), <sq> result without NULLs
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE state NOT IN (
    SELECT status FROM subusers WHERE status IS NOT NULL
) ORDER BY id;

-- case
-- what: .. WHERE <col> NOT IN (<sq>), <sq> returns zero rows
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE state NOT IN (
    SELECT status FROM subusers WHERE status = 'some random status which doesnt exist'
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (<sq>) AND <col> IN (<sq on a table that isn't sharded>)
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
) AND state IN (
    SELECT state FROM substates WHERE shipping = 'quick'
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (WITH c AS (..) SELECT .. FROM c)
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id IN (
    WITH c AS (SELECT id FROM subusers WHERE status = 'VIP') SELECT id FROM c
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (WITH c AS (..) SELECT .. FROM c), where c returns no rows
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id IN (
    WITH c AS (SELECT id FROM subusers WHERE status = 'some random status which doesnt exist') SELECT id FROM c
) ORDER BY id;

-- case
-- what: .. WHERE <col> IN (WITH c AS (..) SELECT .. FROM c), c returns timestamptz column
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id IN (
    WITH c AS (SELECT id, created_at FROM suborders) SELECT id FROM c WHERE created_at > '2026-10-13'
) ORDER BY id;

-- case
-- what: .. (SELECT <agg>(<col>) FROM <st2>), <agg> = count
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id = (
    SELECT count(status) FROM subusers
) ORDER BY id;

-- case
-- what: .. (SELECT <agg>(<col>) FROM <st2>), <agg> = sum
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id + 1 = (
    SELECT sum(id) FROM subusers WHERE status = 'VIP'
) ORDER BY id;

-- case
-- what: .. (SELECT <agg>(<col>) FROM <st2>), <agg> = min
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id = (
    SELECT min(id) FROM subusers WHERE id > 1
) ORDER BY id;

-- case
-- what: .. (SELECT <agg>(<col>) FROM <st2>), <agg> = max
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id = (
    SELECT max(id) FROM subusers WHERE id < 4
) ORDER BY id;

-- case
-- what: .. (SELECT <agg>(<col>) FROM <st2>), <agg> = avg
-- route select: 0,1
-- sql: SELECT avg(id), count(id) AS __pgdog_count_col0, sum(id) AS __pgdog_sum_col0 FROM subusers WHERE id < 4
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id = (SELECT u.c1 FROM unnest($1::pg_catalog._numeric) u(c1)) ORDER BY id
SELECT * FROM suborders WHERE id = (
    SELECT avg(id) FROM subusers WHERE id < 4
) ORDER BY id;

-- case
-- what: .. (SELECT DISTINCT .. FROM <st2>)
-- route select: 0,1
-- route select: 0,1
SELECT * FROM subusers WHERE status = (
    SELECT DISTINCT status FROM subusers WHERE id IN (1, 3)
) ORDER BY id;

-- case
-- what: .. (SELECT .. FROM <st2> ORDER BY .. LIMIT <n>)
-- route select: 0,1
-- route select: 0,1
SELECT * FROM suborders WHERE id IN (
    SELECT id FROM subusers ORDER BY id DESC LIMIT 3
) ORDER BY id;

-- case
-- what: SELECT .. FROM <st1> WHERE <key> = <k1> AND <col> IN (<sq>), <sq> has no key
-- route select: 0,1
-- route select: 1
SELECT * FROM subusers WHERE id = 3 AND status IN (
    SELECT status FROM subusers WHERE username = 'test'
) ORDER BY id;

-- case
-- what: SELECT .. FROM <st1> WHERE <key> = <k1> AND <col> IN (<sq> WHERE <key> = <k1>), same shard
-- route select: 1
SELECT * FROM subusers WHERE id = 3 AND status IN (
    SELECT status FROM subusers WHERE id = 3
) ORDER BY id;

-- case
-- what: .. WHERE <key> = $1 AND <col> IN (<sq> WHERE <key> = $1), same parameter in outer and inner
-- route select: 1
-- route select: 1
-- $1 = 3
SELECT * FROM subusers WHERE id = $1 AND status IN (
    SELECT status FROM subusers WHERE id = $1
) ORDER BY id;

-- case
-- what: subquery present in **third** condition of the WHERE clause
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) ORDER BY id
SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
) ORDER BY id;

-- case
-- what: subquery inside NOT (..) as 2nd condition in AND operator
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id > 0 AND NOT id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) ORDER BY id
SELECT * FROM suborders WHERE id > 0 AND NOT (id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
)) ORDER BY id;

-- case
-- what: There's two subqueries in WHERE
--       The subquery to the right of AND operator has the 'form' of (.. OR ..)
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id > 0 AND (state = 'NC' OR id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))) ORDER BY id
SELECT * FROM suborders WHERE id > 0 AND (state = 'NC' OR id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
)) ORDER BY id;

-- case
-- what: There's two subqueries in WHERE
--       IN, NOT IN operators are used within an AND operator in WHERE 
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE username = 'test3'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) AND NOT id IN (SELECT u.c1 FROM unnest($2::pg_catalog._int8) u(c1)) ORDER BY id
SELECT * FROM suborders WHERE id IN (
    SELECT id FROM subusers WHERE status = 'VIP'
) AND id NOT IN (
    SELECT id FROM subusers WHERE username = 'test3'
) ORDER BY id;

-- case
-- what: CTE inside a subquery within a WHERE clause
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND id IN (WITH c(id) AS (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) SELECT id FROM c) ORDER BY id
SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND id IN (
    WITH c AS (SELECT id FROM subusers WHERE status = 'VIP') SELECT id FROM c
) ORDER BY id;

-- case
-- what: subquery that refers to suborders table however has no FROM clause
--       We can't execute the inner query as a cross-shard subquery because subquery refers to top-level query
-- route select: 0,1
-- sql: SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND EXISTS ( SELECT 1 FROM subusers WHERE subusers.id = suborders.user_id ) ORDER BY id
SELECT * FROM suborders WHERE id > 0 AND state IS NOT NULL AND EXISTS (
    SELECT 1 FROM subusers WHERE subusers.id = suborders.user_id
) ORDER BY id;

-- case
-- what: SELECT <agg>(..) FROM (<sq>) s, <sq> is cross-shard
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE status = 'VIP'
-- route select: any
-- sql: SELECT count(*) FROM (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) s(id)
SELECT count(*) FROM (
    SELECT id FROM subusers WHERE status = 'VIP'
) s;

-- case
-- what: SELECT .. FROM (SELECT .. ORDER BY .. LIMIT <n>) s, the <n> rows come from several shards
-- route select: 0,1
-- route select: any
SELECT s.id, s.username FROM (
    SELECT id, username FROM subusers ORDER BY id DESC LIMIT 3
) s ORDER BY s.id;

-- case
-- what: SELECT .. FROM (<sq>) s ORDER BY .. LIMIT <n>, <sq> is cross-shard
-- route select: 0,1
-- route select: any
SELECT * FROM (
    SELECT * FROM subusers WHERE status IS NOT NULL
) s ORDER BY s.id DESC LIMIT 2;

-- case
-- what: SELECT * FROM (<sq>) s, <sq> returns an array column
-- route select: 0,1
-- route select: any
-- sql: SELECT * FROM (SELECT u.c1, ($2::pg_catalog._varchar)[u.c2 + 1:u.c2 + u.c3] FROM unnest($1::pg_catalog._int8, $3::pg_catalog._int4, $4::pg_catalog._int4) u(c1, c2, c3)) s(id, tags) ORDER BY id
SELECT * FROM (SELECT id, tags FROM subusers) s ORDER BY id;

-- case
-- what: SELECT COUNT(*) FROM (<sq>) s, <sq> only returns constants
-- used by: Rails, which counts at most N rows for .limit(N).count (e.g., FollowRequest.where(..).limit(40).count) with
--          SELECT COUNT(*) FROM (SELECT 1 AS one FROM .. LIMIT N) subquery_for_count
--          - https://github.com/rails/rails/blob/v7.1.4/activerecord/lib/active_record/relation/calculations.rb#L453-L458
--          - https://github.com/rails/rails/blob/v7.1.4/activerecord/lib/active_record/relation/calculations.rb#L626-L639
-- used by: Mastodon, which counts the pending follow requests sent to accounts when the accounts log in with FollowRequest.where(target_account: ..).limit(40).count
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/serializers/rest/credential_account_serializer.rb#L17
-- route select: 0,1
-- route select: any
-- sql: SELECT count(*) FROM (SELECT 1 FROM unnest($1::pg_catalog._int4) u(c1)) subquery_for_count(one)
SELECT COUNT(*) FROM (SELECT 1 AS one FROM subusers WHERE status = 'VIP' LIMIT 40) subquery_for_count;

-- case
-- what: SELECT COUNT(*) FROM (<sq>) s, <sq> only returns constants & returns zero rows
-- used by: Mastodon, which counts the pending follow requests sent to accounts when the accounts log in
--          For accounts without pending follow requests (most accounts), the derived table (SELECT 1 AS one FROM follow_requests WHERE target_account_id = .. LIMIT 40) doesn't return any rows
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/serializers/rest/credential_account_serializer.rb#L17
-- route select: 0,1
-- route select: any
-- sql: SELECT count(*) FROM (SELECT 1 FROM unnest($1::pg_catalog._int4) u(c1)) subquery_for_count(one) WHERE false
SELECT COUNT(*) FROM (SELECT 1 AS one FROM subusers WHERE status = 'nobody' LIMIT 40) subquery_for_count;

-- case
-- what: .. WHERE <col> IN (<sq>), <sq> returns an error
-- route select: 0,1
-- sql: SELECT 1 / 0 FROM subusers
SELECT * FROM subusers WHERE id IN (SELECT 1 / 0 FROM subusers);

-- case
-- what: Derived table with an inner-table that returns an empty response.
--       Want to make sure that the OIDs returned are correct (if present)
--       based on us relying on the first row normally setting them
--       properly in the response via explicit casts.
-- route select: 0,1
-- route select: any
SELECT s.id, s.status FROM (
    SELECT id, status FROM subusers WHERE status = 'some random status which doesnt exist'
) s ORDER BY s.id DESC LIMIT 2;

-- case
-- what: WITH c AS (..) SELECT .. WHERE <col> IN (SELECT .. FROM c)
-- route select: 0,1
-- route select: 0,1
WITH c AS (
    SELECT id FROM subusers WHERE status = 'VIP'
) SELECT * FROM suborders WHERE id IN (
    SELECT id FROM c
) ORDER BY id;

-- case
-- what: WITH c (a, b) AS (..) SELECT .. FROM c
-- route select: 0,1
-- route select: any
WITH c (a, b) AS (
    SELECT id, status FROM subusers
) SELECT a, b FROM c ORDER BY a;

-- case
-- what: WITH c AS (SELECT .. FROM <st1>) SELECT <col>, <agg>(..) FROM c GROUP BY <col>
-- route select: 0,1
-- route select: any
WITH c AS (
    SELECT id, status FROM subusers
) SELECT status, count(*) FROM c GROUP BY status ORDER BY status;

-- case
-- what: WITH a AS (..), b AS (SELECT .. FROM a) .. FROM a JOIN b .., one CTE over another
-- route select: 0,1
-- route select: any
WITH a AS (
    SELECT id, status FROM subusers
), b AS (
    SELECT id FROM a WHERE status = 'VIP'
) SELECT a.id, a.status FROM a JOIN b ON a.id = b.id ORDER BY a.id;

-- case
-- what: WITH a AS (..), b AS (SELECT .. FROM a) .. FROM a JOIN b .., same CTE referenced more than once
-- route select: 0,1
-- route select: any
WITH a AS (
    SELECT id, status FROM subusers
) SELECT x.id, y.id FROM a x JOIN a y ON x.status = y.status ORDER BY x.id, y.id;

-- case
-- what: .. FROM subusers u JOIN suborders o ON u.id = o.user_id (the sharding keys of both tables)
-- used by: Mastodon, which joins accounts to users with Account.joins(:user) on accounts.id = users.account_id
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/lib/feed_manager.rb#L21
-- route select: 0,1
-- sql: SELECT u.id, u.username, o.id AS order_id FROM subusers u JOIN suborders o ON u.id = o.user_id ORDER BY o.id
SELECT u.id, u.username, o.id AS order_id FROM subusers u
JOIN suborders o ON u.id = o.user_id
ORDER BY o.id;

-- case
-- what: JOIN on suborders.id = subusers.id (the sharding key of suborders is user_id, not id)
-- used by: Mastodon, which joins notifications to the accounts that sent the notifications on accounts.id = notifications.from_account_id
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/notification.rb#L108
-- route select: 0,1
-- sql: SELECT u.username, u.id FROM subusers u
-- route select: 0,1
-- sql: SELECT o.id, o.user_id, u.username FROM suborders o JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._text, $2::pg_catalog._int8) u(c1, c2)) u(username, id) ON o.id = u.id ORDER BY o.id
SELECT o.id, o.user_id, u.username FROM suborders o
JOIN subusers u ON o.id = u.id
ORDER BY o.id;

-- case
-- what: JOIN on x.status = y.status (the sharding key of subusers is id)
-- used by: Mastodon, which joins follows to the followed accounts on follows.target_account_id = target_accounts.id to suggest accounts to follow
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/account_suggestions/friends_of_friends_source.rb#L14
-- route select: 0,1
-- sql: SELECT y.id, y.status FROM subusers y
-- route select: 0,1
-- sql: SELECT x.id, y.id, x.id AS __pgdog_order_col0, y.id AS __pgdog_order_col1 FROM subusers x JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text) u(c1, c2)) y(id, status) ON x.status = y.status ORDER BY x.id, y.id
SELECT x.id, y.id FROM subusers x
JOIN subusers y ON x.status = y.status
ORDER BY x.id, y.id;

-- case
-- what: LEFT JOIN on x.status = y.status (the sharding key of subusers is id)
-- used by: Mastodon, which LEFT JOINs accounts to follows on follows.target_account_id = accounts.id to show admins the most followed accounts of a server
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/lib/admin/metrics/dimension/instance_accounts_dimension.rb#L27-L33
-- route select: 0,1
-- sql: SELECT y.id, y.status FROM subusers y
-- route select: 0,1
-- sql: SELECT x.id, y.id, x.id AS __pgdog_order_col0, y.id AS __pgdog_order_col1 FROM subusers x LEFT JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text) u(c1, c2)) y(id, status) ON x.status = y.status ORDER BY x.id, y.id
SELECT x.id, y.id FROM subusers x
LEFT JOIN subusers y ON x.status = y.status
ORDER BY x.id, y.id;

-- case
-- what: .. FROM subusers x CROSS JOIN subusers y
-- used by: not Mastodon or Rails, but CROSS JOIN was free to add, since Postgres parses CROSS JOIN as an inner JOIN without an ON clause
-- route select: 0,1
-- sql: SELECT y.id FROM subusers y
-- route select: 0,1
-- sql: SELECT x.id, y.id FROM subusers x CROSS JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) y(id) ORDER BY 1, 2
SELECT x.id, y.id FROM subusers x
CROSS JOIN subusers y
ORDER BY 1, 2;

-- case
-- what: .. FROM suborders o NATURAL JOIN subusers u (id is the only shared column between the two tables)
-- used by: not Mastodon or Rails, but NATURAL JOIN was free to add, since Postgres parses NATURAL JOIN as an inner JOIN on the shared columns between the two tables
-- route select: 0,1
-- sql: SELECT * FROM subusers u
-- route select: 0,1
-- sql: SELECT o.id, u.username FROM suborders o NATURAL JOIN (SELECT u.c1, u.c2, u.c3, u.c4, u.c5, u.c6, ($7::pg_catalog._varchar)[u.c7 + 1:u.c7 + u.c8], ($10::pg_catalog._int8)[u.c9 + 1:u.c9 + u.c10] FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text, $3::pg_catalog._text, $4::pg_catalog._jsonb, $5::pg_catalog._date, $6::pg_catalog._inet, $8::pg_catalog._int4, $9::pg_catalog._int4, $11::pg_catalog._int4, $12::pg_catalog._int4) u(c1, c2, c3, c4, c5, c6, c7, c8, c9, c10)) u(id, username, status, profile, signed_up, last_ip, tags, media_ids) ORDER BY 1
SELECT o.id, u.username FROM suborders o
NATURAL JOIN subusers u
ORDER BY 1;

-- case
-- what: JOIN on o.id = u.id with username (without a table name) in SELECT
--       username could be a column belonging to either table
-- route select: 0,1
-- sql: SELECT * FROM subusers u
-- route select: 0,1
SELECT o.id, username FROM suborders o
JOIN subusers u ON o.id = u.id
ORDER BY o.id;

-- case
-- what: JOIN on o.id = u.id with u.* in SELECT
-- route select: 0,1
-- sql: SELECT * FROM subusers u
-- route select: 0,1
SELECT o.id, u.* FROM suborders o
JOIN subusers u ON o.id = u.id
ORDER BY o.id;

-- case
-- what: .. FROM suborders o JOIN substates s ON s.state = o.state (substates isn't sharded)
-- used by: Mastodon, which joins statuses to oauth_applications to find the apps that users post with the most
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/lib/annual_report/most_used_apps.rb#L20
-- route select: 0,1
-- sql: SELECT o.id, s.shipping FROM suborders o JOIN substates s ON s.state = o.state ORDER BY o.id
SELECT o.id, s.shipping FROM suborders o
JOIN substates s ON s.state = o.state
ORDER BY o.id;

-- case
-- what: .. FROM "suborders" INNER JOIN "subusers" ON "subusers"."id" = "suborders"."id" (without an alias)
-- used by: Mastodon, which leaves out the notifications from suspended accounts with Notification.without_suspended, i.e., joins(:from_account), which Rails writes without an alias
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/notification.rb#L108
-- route select: 0,1
-- sql: SELECT subusers.username, subusers.id FROM subusers
-- route select: 0,1
-- sql: SELECT suborders.id, subusers.username FROM suborders JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._text, $2::pg_catalog._int8) u(c1, c2)) subusers(username, id) ON subusers.id = suborders.id ORDER BY suborders.id
SELECT "suborders"."id", "subusers"."username" FROM "suborders"
INNER JOIN "subusers" ON "subusers"."id" = "suborders"."id"
ORDER BY "suborders"."id";

-- case
-- what: .. FROM suborders JOIN subusers ON .. WHERE subusers.id = 3
--       We use the name subusers as the alias of the fetched rows, so subusers.id = 3 refers to the fetched rows, not to the table subusers
-- route select: 1
-- sql: SELECT subusers.id FROM subusers WHERE subusers.id = 3
-- route select: 0,1
-- sql: SELECT suborders.id, subusers.id FROM suborders JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) subusers(id) ON subusers.id = suborders.id WHERE subusers.id = 3
SELECT "suborders"."id", "subusers"."id" FROM "suborders"
INNER JOIN "subusers" ON "subusers"."id" = "suborders"."id"
WHERE "subusers"."id" = 3;

-- case
-- what: .. FROM "subusers" LEFT OUTER JOIN "suborders" ON "suborders"."id" = "subusers"."id" (without an alias)
-- used by: Mastodon, which LEFT JOINs statuses to mentions with account.statuses.left_outer_joins(:mentions) to list the posts of other accounts without boosts (exclude_reblogs=true)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/lib/account_statuses_filter.rb#L49
-- route select: 0,1
-- sql: SELECT suborders.id FROM suborders
-- route select: 0,1
-- sql: SELECT subusers.id, suborders.id FROM subusers LEFT JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) suborders(id) ON suborders.id = subusers.id ORDER BY 1, 2
SELECT "subusers"."id", "suborders"."id" FROM "subusers"
LEFT OUTER JOIN "suborders" ON "suborders"."id" = "subusers"."id"
ORDER BY 1, 2;

-- case
-- what: .. FROM suborders JOIN subusers ON .. WHERE suborders.id IN (SELECT .. FROM subusers ..)
--       We rewrite this statement twice (first the subquery in WHERE, then the JOIN)
--       Without the `|=` in `send_query_string`, simple-protocol clients would receive ParseComplete and BindComplete before the rows
-- route select: 0,1
-- sql: SELECT subusers.id FROM subusers WHERE subusers.status = 'VIP'
-- route select: 0,1
-- sql: SELECT subusers.id FROM subusers
-- route select: 0,1
-- sql: SELECT suborders.id FROM suborders JOIN (SELECT u.c1 FROM unnest($2::pg_catalog._int8) u(c1)) subusers(id) ON subusers.id = suborders.id WHERE suborders.id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) ORDER BY 1
SELECT "suborders"."id" FROM "suborders"
INNER JOIN "subusers" ON "subusers"."id" = "suborders"."id"
WHERE "suborders"."id" IN (SELECT "subusers"."id" FROM "subusers" WHERE "subusers"."status" = 'VIP')
ORDER BY 1;

-- case
-- what: .. FROM suborders o JOIN subusers u ON .. WHERE o.user_id = 2 (o.user_id is the sharding key of suborders)
-- used by: Mastodon, which lists the notifications of the current account with current_account.notifications.without_suspended (WHERE notifications.account_id = ..)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/controllers/api/v1/notifications_controller.rb#L59
-- route select: 0
-- sql: SELECT o.id FROM suborders o WHERE o.user_id = 2
-- route select: 1
-- sql: SELECT u.id FROM subusers u WHERE u.id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))
-- route select: 0
-- sql: SELECT o.id, u.id FROM suborders o JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) u(id) ON u.id = o.id WHERE o.user_id = 2 ORDER BY 1, 2
SELECT o.id, u.id FROM suborders o
JOIN subusers u ON u.id = o.id
WHERE o.user_id = 2
ORDER BY 1, 2;

-- case
-- what: .. FROM subusers x LEFT JOIN subpackages y ON x.id = y.order_id (subpackages doesn't have any rows)
--       We send empty unnest(..) arrays in place of subpackages y
-- route select: 0,1
-- sql: SELECT y.id, y.order_id FROM subpackages y
-- route select: 0,1
-- sql: SELECT x.id, y.id FROM subusers x LEFT JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8) u(c1, c2)) y(id, order_id) ON x.id = y.order_id ORDER BY 1, 2
SELECT x.id, y.id FROM subusers x
LEFT JOIN subpackages y ON x.id = y.order_id
ORDER BY 1, 2;

-- case
-- what: JOIN on x.status = y.status with parameters in ON and WHERE
-- route select: 0
-- sql: SELECT x.status FROM subusers x WHERE x.id = $1
-- route select: 0,1
-- sql: SELECT y.id, y.status, y.username FROM subusers y WHERE y.username <> $1 AND y.status IN (SELECT u.c1 FROM unnest($2::pg_catalog._text) u(c1))
-- route select: 0
-- sql: SELECT x.id, y.id FROM subusers x JOIN (SELECT u.c1, u.c2, u.c3 FROM unnest($3::pg_catalog._int8, $4::pg_catalog._text, $5::pg_catalog._text) u(c1, c2, c3)) y(id, status, username) ON x.status = y.status AND y.username <> $2 WHERE x.id = $1 ORDER BY 1, 2
-- $1 = 1
-- $2 = nobody
SELECT x.id, y.id FROM subusers x
JOIN subusers y ON x.status = y.status AND y.username <> $2
WHERE x.id = $1
ORDER BY 1, 2;

-- case
-- what: LEFT JOIN, LEFT JOIN, where the first LEFT JOIN isn't on the sharding keys
-- used by: Mastodon, which LEFT JOINs accounts to follows, account_stats and users to list the accounts that users follow
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/controllers/api/v1/accounts/following_accounts_controller.rb#L32-L37
-- $1 = 1
-- route select: 0
-- sql: SELECT o.id, o.user_id FROM suborders o WHERE o.user_id = $1
-- route select: 0,1
-- sql: SELECT u.id, o.id, m.id FROM subusers u LEFT JOIN (SELECT u.c1, u.c2 FROM unnest($2::pg_catalog._int8, $3::pg_catalog._int8) u(c1, c2)) o(id, user_id) ON o.id = u.id LEFT JOIN suborders m ON m.user_id = u.id WHERE o.user_id = $1 ORDER BY 1, 2, 3
SELECT u.id, o.id, m.id FROM subusers u
LEFT JOIN suborders o ON o.id = u.id
LEFT JOIN suborders m ON m.user_id = u.id
WHERE o.user_id = $1
ORDER BY 1, 2, 3;

-- case
-- what: if we receive JOINs on the sharding keys (here being o.user_id = y.id) to tables that we're already fetching (in this case, table y is joined on x.status = y.status), we then fetch table o too
-- used by: Mastodon, which LEFT JOINs statuses to corresponding reblogs as well as to the accounts of those reblogs to list the statuses of accounts
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/lib/account_statuses_filter.rb#L49-L58
-- route select: 0,1
-- sql: SELECT y.id, y.status FROM subusers y
-- route select: 0,1
-- sql: SELECT o.id, o.user_id FROM suborders o
-- route select: 0,1
-- sql: SELECT x.id, y.id, o.id FROM subusers x JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text) u(c1, c2)) y(id, status) ON x.status = y.status JOIN (SELECT u.c1, u.c2 FROM unnest($3::pg_catalog._int8, $4::pg_catalog._int8) u(c1, c2)) o(id, user_id) ON o.user_id = y.id ORDER BY 1, 2, 3
SELECT x.id, y.id, o.id FROM subusers x
JOIN subusers y ON x.status = y.status
JOIN suborders o ON o.user_id = y.id
ORDER BY 1, 2, 3;

-- case
-- what: three tables joined on the sharding keys
-- used by: Mastodon, which joins accounts to account_stats and users on the account id to list accounts
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/controllers/api/v1/accounts/following_accounts_controller.rb#L32-L34
-- route select: 0,1
-- sql: SELECT u.id, o.id, o2.id FROM subusers u JOIN suborders o ON o.user_id = u.id JOIN suborders o2 ON o2.user_id = u.id ORDER BY 1, 2, 3
SELECT u.id, o.id, o2.id FROM subusers u
JOIN suborders o ON o.user_id = u.id
JOIN suborders o2 ON o2.user_id = u.id
ORDER BY 1, 2, 3;

-- case
-- what: if we have tables that aren't sharded (substates) between sharded tables, we don't fetch them
--       We fetch table u (column o.id isn't a sharding key), and don't fetch table substates seperately, since all shards have all necessary rows of that table w/o our help.
-- route select: 0,1
-- sql: SELECT u.username, u.id FROM subusers u
-- route select: 0,1
-- sql: SELECT o.id, s.shipping, u.username FROM suborders o JOIN substates s ON s.state = o.state JOIN (SELECT u.c1, u.c2 FROM unnest($1::pg_catalog._text, $2::pg_catalog._int8) u(c1, c2)) u(username, id) ON u.id = o.id ORDER BY 1
SELECT o.id, s.shipping, u.username FROM suborders o
JOIN substates s ON s.state = o.state
JOIN subusers u ON u.id = o.id
ORDER BY 1;

-- case
-- what: first table is omnisharded and LEFT JOINed to two sharded tables
-- used by: Mastodon, which loads CSV import rows together with the imports and accounts
--          corresponding to those rows (bulk_import_rows LEFT JOIN bulk_imports LEFT JOIN accounts)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/workers/import/row_worker.rb#L17
-- route select: 0,1
-- sql: SELECT o.id, o.state, o.user_id FROM suborders o WHERE o.state IN (SELECT s.state FROM substates s WHERE s.state = 'CA')
-- route select: 0,1
-- sql: SELECT u.username, u.id FROM subusers u
-- route select: any
-- sql: SELECT s.state, o.id, u.username FROM substates s LEFT JOIN (SELECT u.c1, u.c2, u.c3 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._text, $3::pg_catalog._int8) u(c1, c2, c3)) o(id, state, user_id) ON o.state = s.state LEFT JOIN (SELECT u.c1, u.c2 FROM unnest($4::pg_catalog._text, $5::pg_catalog._int8) u(c1, c2)) u(username, id) ON u.id = o.user_id WHERE s.state = 'CA' ORDER BY 2
SELECT s.state, o.id, u.username FROM substates s
LEFT JOIN suborders o ON o.state = s.state
LEFT JOIN subusers u ON u.id = o.user_id
WHERE s.state = 'CA'
ORDER BY 2;

-- case
-- what: four tables, where only the first JOIN isn't on the sharding keys
-- used by: Mastodon, which joins lists to list_accounts, accounts and users to find the lists that new statuses would go to
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/account/interactions.rb#L261-L265
-- $1 = 1
-- route select: 0
-- sql: SELECT la.id, la.user_id FROM suborders la WHERE la.user_id = $1
-- route select: 0,1
-- sql: SELECT l.id, a.username, mine.id FROM suborders l JOIN (SELECT u.c1, u.c2 FROM unnest($2::pg_catalog._int8, $3::pg_catalog._int8) u(c1, c2)) la(id, user_id) ON la.id = l.id JOIN subusers a ON a.id = l.user_id JOIN suborders mine ON mine.user_id = a.id WHERE la.user_id = $1 ORDER BY 1, 3
SELECT l.id, a.username, mine.id FROM suborders l
JOIN suborders la ON la.id = l.id
JOIN subusers a ON a.id = l.user_id
JOIN suborders mine ON mine.user_id = a.id
WHERE la.user_id = $1
ORDER BY 1, 3;

-- case
-- what: Uses three tables without aliases where only the first JOIN isn't on the sharding keys
-- used by: Mastodon, which writes JOINs without aliases (Rails), e.g., for the lists that new statuses go to
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/account/interactions.rb#L261-L265
-- route select: 0,1
-- sql: SELECT suborders.id FROM suborders
-- route select: 0,1
-- sql: SELECT subusers.id, suborders.id, subposts.id FROM subusers JOIN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) suborders(id) ON suborders.id = subusers.id JOIN subposts ON subposts.account_id = subusers.id ORDER BY 1, 2, 3
SELECT "subusers"."id", "suborders"."id", "subposts"."id" FROM "subusers"
INNER JOIN "suborders" ON "suborders"."id" = "subusers"."id"
INNER JOIN "subposts" ON "subposts"."account_id" = "subusers"."id"
ORDER BY 1, 2, 3;

-- case
-- what: WITH clause attached to a cross-shard JOIN
-- used by: Mastodon, which suggests the accounts that the accounts you follow also follow (friends of friends) with WITH first_degree AS (..) .. accounts JOIN follows .. JOIN account_stats ..
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/account_suggestions/friends_of_friends_source.rb#L10-L39
-- 
-- route select: 0
-- sql: SELECT f.id FROM suborders f WHERE f.user_id = 1
-- route select: 0,1
-- sql: SELECT * FROM suborders o
-- route select: 0,1
-- sql: WITH first_degree(id) AS (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1)) SELECT u.id, o.id, p.id FROM subusers u JOIN (SELECT u.c1, u.c2, u.c3, u.c4 FROM unnest($2::pg_catalog._int8, $3::pg_catalog._int8, $4::pg_catalog._text, $5::pg_catalog._timestamptz) u(c1, c2, c3, c4)) o(id, user_id, state, created_at) ON o.id = u.id JOIN subposts p ON p.account_id = u.id WHERE o.user_id IN (SELECT * FROM first_degree) ORDER BY 1, 2, 3
WITH first_degree AS (
    SELECT f.id FROM suborders f WHERE f.user_id = 1
)
SELECT u.id, o.id, p.id FROM subusers u
JOIN suborders o ON o.id = u.id
JOIN subposts p ON p.account_id = u.id
WHERE o.user_id IN (SELECT * FROM first_degree)
ORDER BY 1, 2, 3;

-- case
-- what: .. WHERE id <= $1 AND id IN (SELECT .. FROM suborders o JOIN subusers u ON .. WHERE o.id >= $2)
-- route select: 0,1
-- sql: SELECT o.id FROM suborders o WHERE o.id >= $1
-- route select: 0,1
-- sql: SELECT u.id FROM subusers u WHERE u.id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))
-- route select: 0,1
-- sql: SELECT u.id FROM suborders o JOIN (SELECT u.c1 FROM unnest($2::pg_catalog._int8) u(c1)) u(id) ON o.id = u.id WHERE o.id >= $1
-- route select: 0,1
-- sql: SELECT id FROM subusers WHERE id <= $1 AND id IN (SELECT u.c1 FROM unnest($2::pg_catalog._int8) u(c1)) ORDER BY id
-- $1 = 3
-- $2 = 2
SELECT id FROM subusers
WHERE id <= $1 AND id IN (SELECT u.id FROM suborders o JOIN subusers u ON o.id = u.id WHERE o.id >= $2)
ORDER BY id;


-- case
-- used by: Mastodon, which uses this kind of query to list ancestors for reply when client opens a thread
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/status/threading_concern.rb#L50-L68
-- route select: 0,1
-- sql: SELECT id, in_reply_to_id, ARRAY[id] FROM subposts WHERE id = 4
-- route select: 0,1
-- sql(4x): WITH search_tree(id, in_reply_to_id, path) AS (SELECT u.c1, u.c2, ($3::pg_catalog._int8)[u.c3 + 1:u.c3 + u.c4] FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $4::pg_catalog._int4, $5::pg_catalog._int4) u(c1, c2, c3, c4)) SELECT subposts.id, subposts.in_reply_to_id, path || subposts.id FROM search_tree JOIN subposts ON subposts.id = search_tree.in_reply_to_id WHERE NOT subposts.id = ANY(path)
-- route select: any
-- sql: WITH RECURSIVE search_tree(id, in_reply_to_id, path) AS (SELECT u.c1, u.c2, ($3::pg_catalog._int8)[u.c3 + 1:u.c3 + u.c4] FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $4::pg_catalog._int4, $5::pg_catalog._int4) u(c1, c2, c3, c4)) SELECT id FROM search_tree ORDER BY path LIMIT 4096
WITH RECURSIVE search_tree(id, in_reply_to_id, path) AS (
    SELECT id, in_reply_to_id, ARRAY[id] FROM subposts WHERE id = 4
    UNION ALL
    SELECT subposts.id, subposts.in_reply_to_id, path || subposts.id
    FROM search_tree
    JOIN subposts ON subposts.id = search_tree.in_reply_to_id
    WHERE NOT subposts.id = ANY(path)
)
SELECT id FROM search_tree ORDER BY path LIMIT 4096;

-- case
-- used by: Mastodon, which lists the replies (**with a limit**) below a post when **signed-out** visitor opens a thread
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/status/threading_concern.rb#L70-L90
-- route select: 0,1
-- sql: SELECT id, ARRAY[id] FROM subposts WHERE id = 1
-- route select: 0,1
-- sql(2x): WITH search_tree(id, path) AS (SELECT u.c1, ($2::pg_catalog._int8)[u.c2 + 1:u.c2 + u.c3] FROM unnest($1::pg_catalog._int8, $3::pg_catalog._int4, $4::pg_catalog._int4) u(c1, c2, c3)) SELECT subposts.id, path || subposts.id FROM search_tree JOIN subposts ON subposts.in_reply_to_id = search_tree.id WHERE COALESCE(array_length(path, 1) < 2, true) AND NOT subposts.id = ANY(path)
-- route select: any
-- sql: WITH RECURSIVE search_tree(id, path) AS (SELECT u.c1, ($2::pg_catalog._int8)[u.c2 + 1:u.c2 + u.c3] FROM unnest($1::pg_catalog._int8, $3::pg_catalog._int4, $4::pg_catalog._int4) u(c1, c2, c3)) SELECT id FROM search_tree ORDER BY path LIMIT 61
WITH RECURSIVE search_tree(id, path) AS (
    SELECT id, ARRAY[id] FROM subposts WHERE id = 1
    UNION ALL
    SELECT subposts.id, path || subposts.id
    FROM search_tree
    JOIN subposts ON subposts.in_reply_to_id = search_tree.id
    WHERE COALESCE(array_length(path, 1) < 2, TRUE) AND NOT subposts.id = ANY(path)
)
SELECT id FROM search_tree ORDER BY path LIMIT 61;

-- case
-- used by: Mastodon, which lists the replies below a post when a **signed-in** user opens a thread
--          (**with no limit**; vs the one above, which did have a limit)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/status/threading_concern.rb#L70-L90
-- route select: 0,1
-- sql: SELECT id, ARRAY[id] FROM subposts WHERE id = 1
-- route select: 0,1
-- sql(4x): WITH search_tree(id, path) AS (SELECT u.c1, ($2::pg_catalog._int8)[u.c2 + 1:u.c2 + u.c3] FROM unnest($1::pg_catalog._int8, $3::pg_catalog._int4, $4::pg_catalog._int4) u(c1, c2, c3)) SELECT subposts.id, path || subposts.id FROM search_tree JOIN subposts ON subposts.in_reply_to_id = search_tree.id WHERE COALESCE(array_length(path, 1) < NULL, true) AND NOT subposts.id = ANY(path)
-- route select: any
-- sql: WITH RECURSIVE search_tree(id, path) AS (SELECT u.c1, ($2::pg_catalog._int8)[u.c2 + 1:u.c2 + u.c3] FROM unnest($1::pg_catalog._int8, $3::pg_catalog._int4, $4::pg_catalog._int4) u(c1, c2, c3)) SELECT id FROM search_tree ORDER BY path LIMIT 4097
WITH RECURSIVE search_tree(id, path) AS (
    SELECT id, ARRAY[id] FROM subposts WHERE id = 1
    UNION ALL
    SELECT subposts.id, path || subposts.id
    FROM search_tree
    JOIN subposts ON subposts.in_reply_to_id = search_tree.id
    WHERE COALESCE(array_length(path, 1) < NULL, TRUE) AND NOT subposts.id = ANY(path)
)
SELECT id FROM search_tree ORDER BY path LIMIT 4097;

-- case
-- used by: Mastodon, which only shows a direct message from a stranger if the stranger replies to a direct message from you
--          (Mastodon walks up the thread to find your direct message to the stranger)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/services/notify_service.rb#L79-L96
-- route select: 0,1
-- sql: SELECT s.id FROM subposts s WHERE s.id = 4
-- route select: 1
-- sql: SELECT m.id, m.silent, m.account_id, m.status_id FROM submentions m WHERE m.silent = false AND m.account_id = 3 AND m.status_id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))
-- route select: 0,1
-- sql: SELECT s.id, s.in_reply_to_id, m.id, ARRAY[s.id], 0 FROM subposts s LEFT JOIN (SELECT u.c1, u.c2, u.c3, u.c4 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._bool, $3::pg_catalog._int8, $4::pg_catalog._int8) u(c1, c2, c3, c4)) m(id, silent, account_id, status_id) ON m.silent = false AND m.account_id = 3 AND m.status_id = s.id WHERE s.id = 4
-- route select: 1
-- sql(2x): SELECT * FROM submentions m WHERE m.silent = false AND m.account_id = 3
-- route select: 0,1
-- sql(2x): WITH ancestors(id, in_reply_to_id, mention_id, path, depth) AS (SELECT u.c1, u.c2, u.c3, ($4::pg_catalog._int8)[u.c4 + 1:u.c4 + u.c5], u.c6 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $3::pg_catalog._int8, $5::pg_catalog._int4, $6::pg_catalog._int4, $7::pg_catalog._int4) u(c1, c2, c3, c4, c5, c6)) SELECT s.id, s.in_reply_to_id, m.id, ancestors.path || s.id, ancestors.depth + 1 FROM ancestors JOIN subposts s ON s.id = ancestors.in_reply_to_id LEFT JOIN (SELECT u.c1, u.c2, u.c3, u.c4 FROM unnest($8::pg_catalog._int8, $9::pg_catalog._int8, $10::pg_catalog._int8, $11::pg_catalog._bool) u(c1, c2, c3, c4)) m(id, status_id, account_id, silent) ON m.silent = false AND m.account_id = 3 AND m.status_id = s.id AND s.account_id = 1 WHERE ancestors.mention_id IS NULL AND NOT s.id = ANY(path) AND ancestors.depth < 100
-- route select: 0
-- sql: WITH RECURSIVE ancestors(id, in_reply_to_id, mention_id, path, depth) AS (SELECT u.c1, u.c2, u.c3, ($4::pg_catalog._int8)[u.c4 + 1:u.c4 + u.c5], u.c6 FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $3::pg_catalog._int8, $5::pg_catalog._int4, $6::pg_catalog._int4, $7::pg_catalog._int4) u(c1, c2, c3, c4, c5, c6)) SELECT count(*) FROM ancestors JOIN subposts s ON s.id = ancestors.id WHERE ancestors.mention_id IS NOT NULL AND s.account_id = 1
WITH RECURSIVE ancestors(id, in_reply_to_id, mention_id, path, depth) AS (
    SELECT s.id, s.in_reply_to_id, m.id, ARRAY[s.id], 0
    FROM subposts s
    LEFT JOIN submentions m ON m.silent = FALSE AND m.account_id = 3 AND m.status_id = s.id
    WHERE s.id = 4
    UNION ALL
    SELECT s.id, s.in_reply_to_id, m.id, ancestors.path || s.id, ancestors.depth + 1
    FROM ancestors
    JOIN subposts s ON s.id = ancestors.in_reply_to_id
    LEFT JOIN submentions m ON m.silent = FALSE AND m.account_id = 3 AND m.status_id = s.id AND s.account_id = 1
    WHERE ancestors.mention_id IS NULL AND NOT s.id = ANY(path) AND ancestors.depth < 100
)
SELECT COUNT(*) FROM ancestors
JOIN subposts s ON s.id = ancestors.id
WHERE ancestors.mention_id IS NOT NULL AND s.account_id = 1;

-- case
-- used by: Mastodon, which combines similar notifications into one entry (e.g., "ana and 2 others favourited your post")
--          and lists only the newest notification for each entry
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/notification.rb#L199-L228
-- $1 = 1
-- $2 = 1
-- $3 = 40
-- route select: 0
-- sql(5x): SELECT subnotifications.from_account_id FROM subnotifications WHERE subnotifications.account_id = $1
-- route select: 0,1
-- sql(5x): SELECT subusers.id FROM subusers WHERE subusers.id IN (SELECT u.c1 FROM unnest($1::pg_catalog._int8) u(c1))
-- route select: 0
-- sql: SELECT subnotifications.*, ARRAY[COALESCE(subnotifications.group_key, 'ungrouped-' || subnotifications.id)] AS groups FROM subnotifications JOIN (SELECT u.c1 FROM unnest($3::pg_catalog._int8) u(c1)) subusers(id) ON subusers.id = subnotifications.from_account_id WHERE subnotifications.account_id = $1 ORDER BY subnotifications.id DESC LIMIT $2
-- route select: 0
-- sql(4x): WITH grouped_notifications(id, account_id, from_account_id, group_key, groups) AS (SELECT u.c1, u.c2, u.c3, u.c4, ($7::pg_catalog._text)[u.c5 + 1:u.c5 + u.c6] FROM unnest($3::pg_catalog._int8, $4::pg_catalog._int8, $5::pg_catalog._int8, $6::pg_catalog._text, $8::pg_catalog._int4, $9::pg_catalog._int4) u(c1, c2, c3, c4, c5, c6)) SELECT notifications.*, array_append(wt.groups, COALESCE(notifications.group_key, 'ungrouped-' || notifications.id)) AS groups FROM (SELECT id, groups FROM grouped_notifications WHERE array_length(grouped_notifications.groups, 1) < 40) wt, LATERAL (SELECT subnotifications.* FROM subnotifications JOIN (SELECT u.c1 FROM unnest($10::pg_catalog._int8) u(c1)) subusers(id) ON subusers.id = subnotifications.from_account_id WHERE subnotifications.account_id = $1 AND subnotifications.id < wt.id AND NOT COALESCE(subnotifications.group_key, 'ungrouped-' || subnotifications.id) = ANY(wt.groups) ORDER BY subnotifications.id DESC LIMIT $2) notifications
-- route select: any
-- sql: WITH RECURSIVE grouped_notifications(id, account_id, from_account_id, group_key, groups) AS (SELECT u.c1, u.c2, u.c3, u.c4, ($6::pg_catalog._text)[u.c5 + 1:u.c5 + u.c6] FROM unnest($2::pg_catalog._int8, $3::pg_catalog._int8, $4::pg_catalog._int8, $5::pg_catalog._text, $7::pg_catalog._int4, $8::pg_catalog._int4) u(c1, c2, c3, c4, c5, c6)) SELECT notifications.* FROM grouped_notifications notifications ORDER BY notifications.id DESC LIMIT $1
WITH RECURSIVE grouped_notifications AS (
    (SELECT subnotifications.*, ARRAY[COALESCE(subnotifications.group_key, 'ungrouped-' || subnotifications.id)] AS groups
    FROM subnotifications
    INNER JOIN subusers ON subusers.id = subnotifications.from_account_id
    WHERE subnotifications.account_id = $1
    ORDER BY subnotifications.id DESC LIMIT $2)
    UNION ALL
    (SELECT notifications.*, array_append(wt.groups, COALESCE(notifications.group_key, 'ungrouped-' || notifications.id)) AS groups
    FROM (SELECT id, groups FROM grouped_notifications WHERE (array_length(grouped_notifications.groups, 1) < 40)) wt,
    LATERAL (
        SELECT subnotifications.* FROM subnotifications
        INNER JOIN subusers ON subusers.id = subnotifications.from_account_id
        WHERE subnotifications.account_id = $1
        AND (subnotifications.id < wt.id)
        AND NOT (COALESCE(subnotifications.group_key, 'ungrouped-' || subnotifications.id) = ANY(wt.groups))
        ORDER BY subnotifications.id DESC LIMIT $2
    ) notifications)
)
SELECT notifications.* FROM grouped_notifications AS notifications ORDER BY notifications.id DESC LIMIT $3;

-- case
-- used by: Mastodon, which lists the ancestors of a reply when a client opens a thread
--          tests cycle case where we must send path correctly or we'll get an error from infinite loop (when hit fetch limit)
--          - https://github.com/mastodon/mastodon/blob/v4.3.0/app/models/concerns/status/threading_concern.rb#L50-L68
-- route select: 0,1
-- sql: SELECT id, in_reply_to_id, ARRAY[id] FROM subposts WHERE id = 6
-- route select: 0,1
-- sql(2x): WITH search_tree(id, in_reply_to_id, path) AS (SELECT u.c1, u.c2, ($3::pg_catalog._int8)[u.c3 + 1:u.c3 + u.c4] FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $4::pg_catalog._int4, $5::pg_catalog._int4) u(c1, c2, c3, c4)) SELECT subposts.id, subposts.in_reply_to_id, path || subposts.id FROM search_tree JOIN subposts ON subposts.id = search_tree.in_reply_to_id WHERE NOT subposts.id = ANY(path)
-- route select: any
-- sql: WITH RECURSIVE search_tree(id, in_reply_to_id, path) AS (SELECT u.c1, u.c2, ($3::pg_catalog._int8)[u.c3 + 1:u.c3 + u.c4] FROM unnest($1::pg_catalog._int8, $2::pg_catalog._int8, $4::pg_catalog._int4, $5::pg_catalog._int4) u(c1, c2, c3, c4)) SELECT id FROM search_tree ORDER BY path LIMIT 4096
WITH RECURSIVE search_tree(id, in_reply_to_id, path) AS (
    SELECT id, in_reply_to_id, ARRAY[id] FROM subposts WHERE id = 6
    UNION ALL
    SELECT subposts.id, subposts.in_reply_to_id, path || subposts.id
    FROM search_tree
    JOIN subposts ON subposts.id = search_tree.in_reply_to_id
    WHERE NOT subposts.id = ANY(path)
)
SELECT id FROM search_tree ORDER BY path LIMIT 4096;

-- case
-- what: WITH RECURSIVE clause + UNION and numeric column
-- error: cross-shard recursive CTEs with UNION are not supported if a column has a type whose equal values can have different bytes than each other (e.g., numeric, real or interval)
-- route select: 0
-- sql: SELECT id * 1.0 FROM subposts WHERE account_id = 1
WITH RECURSIVE t(id) AS (
    SELECT id * 1.0 FROM subposts WHERE account_id = 1
    UNION
    SELECT p.id * 1.0 FROM t JOIN subposts p ON p.id = t.id + 1
)
SELECT id FROM t;

-- case
-- what: WITH RECURSIVE clause + LIMIT inside LATERAL after UNION ALL
-- error: cross-shard recursive CTEs are not supported if the recursive member is cross-shard and the query has one or more of [LIMIT, OFFSET, DISTINCT, GROUP BY, HAVING, an aggregate or a window function]
-- route select: 0
-- sql: SELECT id FROM subposts WHERE account_id = 1
WITH RECURSIVE t(id) AS (
    SELECT id FROM subposts WHERE account_id = 1
    UNION ALL
    SELECT n.id FROM t, LATERAL (SELECT p.id FROM subposts p WHERE p.id > t.id ORDER BY p.id LIMIT 1) n
)
SELECT id FROM t;
