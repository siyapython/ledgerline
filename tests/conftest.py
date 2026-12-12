"""Test fixtures. Tests need a real Postgres (the guarantees live in the DB).

`make test` runs them against the `ledgerline_test` database that docker
compose creates. Each test gets a freshly rebuilt schema.
"""

import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import FailureConfig, Settings
from app.db import make_pool
from app.main import create_app
from app.processor import FakeProcessor

TEST_DB = os.getenv("TEST_DATABASE_URL", "postgresql://ledgerline:ledgerline@localhost:5432/ledgerline_test")
SCHEMA = (Path(__file__).resolve().parents[1] / "db" / "schema.sql").read_text()


@pytest.fixture(scope="session")
def pool():
    db_name = TEST_DB.rsplit("/", 1)[-1].split("?")[0]
    if not db_name.endswith("_test"):
        pytest.exit(f"Refusing to run tests against '{db_name}': it wipes the database. Use a *_test DB.")
    # prepare_threshold=None: no server-side prepared statements, since we drop
    # and recreate the schema between tests.
    p = make_pool(TEST_DB, max_size=30, prepare_threshold=None)
    yield p
    p.close()


@pytest.fixture
def db(pool):
    with pool.connection() as conn:
        conn.execute("DROP SCHEMA IF EXISTS processor CASCADE; DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.execute(SCHEMA)
    return pool


@pytest.fixture
def settings():
    return Settings(database_url=TEST_DB, idempotency_lock_timeout_s=30.0, stuck_after_s=60.0)


@pytest.fixture
def processor(db):
    return FakeProcessor(db, FailureConfig(), seed=42)


@pytest.fixture
def client(db, processor, settings):
    with TestClient(create_app(settings, pool=db, processor=processor)) as c:
        yield c


@pytest.fixture
def pay(client):
    """Helper: create a payment, return (status_code, json)."""
    counter = iter(range(1_000_000))

    def _pay(amount_cents=4000, merchant_id="m_1", capture=True, key=None):
        key = key or f"test-key-{next(counter)}"
        r = client.post("/payments", json={"amount_cents": amount_cents, "merchant_id": merchant_id,
                                           "capture": capture}, headers={"Idempotency-Key": key})
        return r.status_code, r.json()

    return _pay


def balance(client, account_id: str) -> int:
    r = client.get(f"/accounts/{account_id}/balance")
    return r.json()["balance_cents"] if r.status_code == 200 else 0
