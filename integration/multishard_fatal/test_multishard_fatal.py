"""
A backend that Postgres terminates while a cross-shard read-only transaction
sits idle on it must not mark its replica pool unhealthy or ban the replica.

See https://github.com/pgdogdev/pgdog/issues/2158.
"""

import asyncio
import csv
import io
import subprocess

import asyncpg
import pytest

DATABASE = "multishard_fatal"
DSN = f"postgres://pgdog:pgdog@127.0.0.1:6432/{DATABASE}"
ADMIN_DSN = "postgres://admin:pgdog@127.0.0.1:6432/admin"
POSTGRES_DSN = "postgres://pgdog:pgdog@127.0.0.1:5432/shard_0"


def settle_seconds():
    with open("/proc/sys/net/ipv4/tcp_fin_timeout") as f:
        return int(f.read()) + 15


def show_pools():
    output = subprocess.run(
        ["psql", ADMIN_DSN, "--csv", "-c", "SHOW POOLS"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [
        row
        for row in csv.DictReader(io.StringIO(output))
        if row["database"] == DATABASE
    ]


def is_true(value):
    return value in ("t", "true")


async def terminate_idle_in_transaction():
    conn = await asyncpg.connect(POSTGRES_DSN)
    try:
        return await conn.fetch(
            "SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = 'shard_0' AND state = 'idle in transaction' "
            "AND query LIKE '%FROM multishard_fatal%'"
        )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_terminated_idle_multishard_backend_does_not_ban_replica():
    pools = show_pools()
    assert len(pools) == 4, pools
    for pool in pools:
        assert not is_true(pool["banned"]), pool
        assert int(pool["errors"]) == 0, pool

    client = await asyncpg.connect(DSN, statement_cache_size=0)
    try:
        await client.execute("BEGIN READ ONLY")
        rows = await client.fetch("SELECT id FROM multishard_fatal")
        assert len(rows) == 200

        terminated = await terminate_idle_in_transaction()
        assert len(terminated) == 1, terminated

        await asyncio.sleep(settle_seconds())
    finally:
        client.terminate()

    await asyncio.sleep(2)

    for pool in show_pools():
        assert int(pool["errors"]) == 0, pool
        assert is_true(pool["healthy"]), pool
        assert not is_true(pool["banned"]), pool
