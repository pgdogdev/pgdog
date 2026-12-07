"""Django ORM through PgDog: QuerySet.iterator() and server-side cursors.

In autocommit mode Django declares the cursor WITH HOLD, so every FETCH must
reach the server connection that ran DECLARE.
See https://github.com/pgdogdev/pgdog/issues/1889
"""

from itertools import islice

import django
import psycopg
import pytest
from django.conf import settings
from django.db import connections, models, transaction
from globals import admin, no_out_of_sync

ROWS = 2000
CHUNK = 100

BASE = {
    "ENGINE": "django.db.backends.postgresql",
    "HOST": "127.0.0.1",
    "PORT": 6432,
    "NAME": "pgdog",
    "USER": "pgdog",
    "PASSWORD": "pgdog",
}

if not settings.configured:
    settings.configure(
        DATABASES={
            "default": BASE,
            "other": {**BASE},
            "session": {**BASE, "USER": "pgdog_session"},
            "session_other": {**BASE, "USER": "pgdog_session"},
            "client_side": {**BASE, "DISABLE_SERVER_SIDE_CURSORS": True},
        },
        INSTALLED_APPS=[],
        DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
    )
    django.setup()


class Item(models.Model):
    value = models.TextField()

    class Meta:
        app_label = "pgdog_django"
        db_table = "django_iterator_items"
        managed = False


@pytest.fixture(scope="module", autouse=True)
def items():
    with connections["default"].cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS django_iterator_items")
        cur.execute(
            "CREATE TABLE django_iterator_items "
            "(id BIGSERIAL PRIMARY KEY, value TEXT NOT NULL)"
        )
        cur.execute(
            "INSERT INTO django_iterator_items (value) "
            "SELECT 'row ' || g FROM generate_series(1, %s) AS g",
            [ROWS],
        )
    yield
    with connections["default"].cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS django_iterator_items")
    connections.close_all()

    # The xfail test leaves WITH HOLD cursors open on whichever server
    # connections its FETCH missed. Replace those connections so later tests
    # start clean.
    adm = admin()
    adm.cursor().execute("RECONNECT")
    adm.close()


def read_with_other_client(using, other):
    """Read all rows with iterator(). Between the first and the second FETCH,
    the `other` client holds a server connection in a transaction. The pool
    reuses the most recent idle connection, so `other` gets the connection
    that ran DECLARE if `using` released it.
    """
    rows = Item.objects.using(using).iterator(chunk_size=CHUNK)
    count = sum(1 for _ in islice(rows, CHUNK))
    with transaction.atomic(using=other):
        Item.objects.using(other).filter(pk=0).update(value="")
        count += sum(1 for _ in rows)
    return count


def test_iterator_inside_transaction():
    with transaction.atomic():
        assert read_with_other_client("default", "other") == ROWS
    no_out_of_sync()


def test_iterator_session_mode_user():
    assert read_with_other_client("session", "session_other") == ROWS
    no_out_of_sync()


def test_iterator_client_side_cursors():
    assert read_with_other_client("client_side", "other") == ROWS
    no_out_of_sync()


@pytest.mark.xfail(
    reason="WITH HOLD cursors are not pinned to one server connection yet: "
    "https://github.com/pgdogdev/pgdog/issues/1889",
    raises=psycopg.errors.InvalidCursorName,
    strict=True,
)
def test_iterator_autocommit_with_hold():
    assert read_with_other_client("default", "other") == ROWS
