"""
When Postgres terminates a backend bound to an idle transaction, PgDog must
read the FATAL and disconnect the client, on both single-shard and cross-shard
bindings.

See https://github.com/pgdogdev/pgdog/issues/2158.
"""

import asyncio
import uuid

import asyncpg
import pytest
from globals import sharded_async


async def terminate(marker, database=None):
    conn = await asyncpg.connect(
        user="pgdog",
        password="pgdog",
        database="shard_0",
        host="127.0.0.1",
        port=5432,
    )
    try:
        return await conn.fetch(
            "SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE state = 'idle in transaction' AND query LIKE $1 "
            "AND ($2::text IS NULL OR datname = $2)",
            f"%{marker}%",
            database,
        )
    finally:
        await conn.close()


async def wait_closed(conn):
    for _ in range(50):
        if conn.is_closed():
            return True
        await asyncio.sleep(0.1)
    return False


async def assert_disconnected_after_terminate(query, database):
    marker = uuid.uuid4().hex
    conn = await sharded_async()
    try:
        await conn.execute("BEGIN READ ONLY")
        await conn.execute(query.format(marker=marker))

        terminated = await terminate(marker, database)
        assert len(terminated) == 1, terminated

        assert await wait_closed(
            conn
        ), "PgDog must disconnect the client when its idle backend is terminated"
    finally:
        conn.terminate()


@pytest.mark.asyncio
async def test_terminated_idle_direct_backend_disconnects_client():
    await assert_disconnected_after_terminate(
        "SELECT '{marker}', id FROM sharded WHERE id = 1", None
    )


@pytest.mark.asyncio
async def test_terminated_idle_multishard_backend_disconnects_client():
    await assert_disconnected_after_terminate(
        "SELECT '{marker}', id FROM sharded", "shard_0"
    )
