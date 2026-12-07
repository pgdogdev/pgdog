"""Django ORM through PgDog: QuerySet.iterator() and server-side cursors.

In autocommit mode Django declares the cursor WITH HOLD, so every FETCH must
reach the server connection that ran DECLARE.
See https://github.com/pgdogdev/pgdog/issues/1889
"""

import threading
import time

import django
import psycopg
import pytest
from django.conf import settings
from django.db import connections, models, transaction

ROWS = 2000
CLIENTS = 6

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
            "session": {**BASE, "USER": "pgdog_session"},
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
    with psycopg.connect(
        "dbname=admin user=admin password=pgdog host=127.0.0.1 port=6432",
        autocommit=True,
    ) as conn:
        conn.execute("RECONNECT")


def count_rows(using="default"):
    count = 0
    for _ in Item.objects.using(using).iterator(chunk_size=100):
        count += 1
        if count % 100 == 0:
            time.sleep(0.01)  # let other clients run between FETCH calls
    return count


def run_clients(work):
    """Run `work` in CLIENTS threads at once. Returns (results, errors)."""
    results, errors = [], []
    start = threading.Barrier(CLIENTS)

    def client():
        try:
            start.wait(timeout=10)
            results.append(work())
        except Exception as error:
            errors.append(error)
        finally:
            connections.close_all()

    threads = [threading.Thread(target=client) for _ in range(CLIENTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    return results, errors


def test_iterator_inside_transaction():
    def work():
        with transaction.atomic():
            return count_rows()

    results, errors = run_clients(work)
    assert errors == []
    assert results == [ROWS] * CLIENTS


def test_iterator_session_mode_user():
    results, errors = run_clients(lambda: count_rows("session"))
    assert errors == []
    assert results == [ROWS] * CLIENTS


def test_iterator_client_side_cursors():
    results, errors = run_clients(lambda: count_rows("client_side"))
    assert errors == []
    assert results == [ROWS] * CLIENTS


@pytest.mark.xfail(
    reason="WITH HOLD cursors are not pinned to one server connection yet: "
    "https://github.com/pgdogdev/pgdog/issues/1889",
    strict=False,
)
def test_iterator_autocommit_with_hold():
    results, errors = run_clients(count_rows)
    assert errors == []
    assert results == [ROWS] * CLIENTS
