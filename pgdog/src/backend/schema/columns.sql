SELECT
    c.table_catalog::text,
    c.table_schema::text,
    c.table_name::text,
    c.column_name::text,
    COALESCE(c.column_default, CASE WHEN c.is_identity = 'YES' THEN 'generated ' || lower(c.identity_generation) || ' as identity' ELSE NULL END)::text AS column_default,
    (c.is_nullable != 'NO')::text AS is_nullable,
    c.data_type::text,
    c.ordinal_position::int,
    (pk.column_name IS NOT NULL)::text AS is_primary_key,
    (c.is_generated = 'ALWAYS')::text AS is_generated,
    c.udt_schema::text,
    c.udt_name::text
FROM
    information_schema.columns c
LEFT JOIN (
    SELECT
        n.nspname AS table_schema,
        cl.relname AS table_name,
        a.attname AS column_name
    FROM
        pg_catalog.pg_constraint con
    JOIN
        pg_catalog.pg_class cl ON cl.oid = con.conrelid
    JOIN
        pg_catalog.pg_namespace n ON n.oid = cl.relnamespace
    JOIN
        pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = ANY (con.conkey)
    WHERE
        con.contype = 'p'
) pk ON c.table_schema = pk.table_schema
    AND c.table_name = pk.table_name
    AND c.column_name = pk.column_name
WHERE
    c.table_schema NOT IN ('pg_catalog', 'information_schema')

UNION ALL

-- Materialized views are not in information_schema.columns
SELECT
    current_database()::text AS table_catalog,
    n.nspname::text AS table_schema,
    cls.relname::text AS table_name,
    a.attname::text AS column_name,
    pg_get_expr(d.adbin, d.adrelid)::text AS column_default,
    (NOT a.attnotnull)::text AS is_nullable,
    pg_catalog.format_type(a.atttypid, a.atttypmod)::text AS data_type,
    a.attnum::int AS ordinal_position,
    'false'::text AS is_primary_key,
    'false'::text AS is_generated,
    type_namespace.nspname::text AS udt_schema,
    t.typname::text AS udt_name
FROM
    pg_catalog.pg_class cls
JOIN
    pg_catalog.pg_namespace n ON n.oid = cls.relnamespace
JOIN
    pg_catalog.pg_attribute a ON a.attrelid = cls.oid
JOIN
    pg_catalog.pg_type t ON t.oid = a.atttypid
JOIN
    pg_catalog.pg_namespace type_namespace ON type_namespace.oid = t.typnamespace
LEFT JOIN
    pg_catalog.pg_attrdef d ON d.adrelid = cls.oid AND d.adnum = a.attnum
WHERE
    cls.relkind = 'm'
    AND a.attnum > 0
    AND NOT a.attisdropped
    AND n.nspname NOT IN ('pg_catalog', 'information_schema')

ORDER BY
    table_schema, table_name, ordinal_position;
