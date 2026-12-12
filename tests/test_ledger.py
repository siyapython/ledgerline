"""The ledger's guarantees, checked against a real database."""

import psycopg
import pytest

from app import ledger
from app.db import transaction
from app.ledger import Line, UnbalancedEntry


def test_balances_are_derived_from_entries(db):
    with transaction(db) as conn:
        ledger.ensure_account(conn, "merchant:m_1", "liability")
        ledger.post_entry(conn, "capture:test", ledger.capture_lines("m_1", 4000, 146))
    with db.connection() as conn:
        assert ledger.balance(conn, ledger.RECEIVABLE)["balance_cents"] == 4000
        assert ledger.balance(conn, "merchant:m_1")["balance_cents"] == 3854
        assert ledger.balance(conn, ledger.FEES)["balance_cents"] == 146


def test_unbalanced_entry_is_rejected_in_code(db):
    with pytest.raises(UnbalancedEntry):
        with transaction(db) as conn:
            ledger.post_entry(conn, "bad", [Line(ledger.BANK, 100), Line(ledger.FEES, -99)])


def test_database_rejects_unbalanced_entry_even_if_code_is_buggy(db):
    """Defense in depth: bypass post_entry() and write raw SQL. The DB still says no."""
    with pytest.raises(psycopg.errors.CheckViolation):
        with transaction(db) as conn:
            conn.execute("INSERT INTO journal_entries (id, ref) VALUES (gen_random_uuid(), 'raw')")
            conn.execute(
                "INSERT INTO ledger_lines (entry_id, account_id, amount_cents) "
                "SELECT id, 'platform:bank_cash', 100 FROM journal_entries WHERE ref = 'raw'"
            )
    with db.connection() as conn:
        assert conn.execute("SELECT count(*) AS n FROM journal_entries").fetchone()["n"] == 0


def test_ledger_is_append_only(db):
    with transaction(db) as conn:
        ledger.post_entry(conn, "settle:x", ledger.settle_lines(500))
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with db.connection() as conn:
            conn.execute("UPDATE ledger_lines SET amount_cents = 1")
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        with db.connection() as conn:
            conn.execute("DELETE FROM journal_entries")


def test_posting_is_idempotent_on_ref(db):
    with transaction(db) as conn:
        first, created1 = ledger.post_entry(conn, "settle:y", ledger.settle_lines(500))
        second, created2 = ledger.post_entry(conn, "settle:y", ledger.settle_lines(500))
    assert first == second and created1 and not created2
    with db.connection() as conn:
        assert ledger.balance(conn, ledger.BANK)["balance_cents"] == 500
