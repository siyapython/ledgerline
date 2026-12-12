"""Payment flows: create (authorize, optionally capture), capture, refund, cancel.

Every handler follows the same three-phase shape:

    Phase 1  (our DB txn)       load or create the payment
    Phase 2  (NO txn)           call the processor; idempotent, retried on timeout
    Phase 3  (our DB txn)       apply the result: state change + ledger entry
                                + outbox event + stored idempotent response,
                                ALL in one transaction

Why no transaction around Phase 2? You can't roll back a network call. Holding a
DB transaction open while waiting on a slow third party also ties up connections
and locks. So we make each phase safe to re-run instead.
"""

import random
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg_pool import ConnectionPool

from app import idempotency, ledger, outbox
from app.config import Settings
from app.db import transaction
from app.fees import compute_fee
from app.idempotency import Claimed, SimulatedCrash, error_body
from app.processor import (Charge, FakeProcessor, ProcessorError, ProcessorTimeout,
                           call_with_retries)
from app.state_machine import INTERNAL, PENDING, Status, check_transition


class ConcurrentUpdate(Exception):
    """Someone else changed the payment between our read and our write."""


# --- data access ---------------------------------------------------------------

def get_payment(conn: Connection, payment_id: UUID, for_update: bool = False) -> dict | None:
    sql = "SELECT * FROM payments WHERE id = %s" + (" FOR UPDATE" if for_update else "")
    return conn.execute(sql, (payment_id,)).fetchone()


def serialize(p: dict) -> dict:
    return {
        "id": str(p["id"]),
        "object": "payment",
        "merchant_id": p["merchant_id"],
        "amount_cents": p["amount_cents"],
        "fee_cents": p["fee_cents"],
        "currency": p["currency"],
        "status": p["status"],
        "failure_reason": p["failure_reason"],
        "settled": p["settled_at"] is not None,
        "created_at": p["created_at"].isoformat(),
        "updated_at": p["updated_at"].isoformat(),
    }


def transition(conn: Connection, p: dict, to: Status, reason: str | None = None) -> dict:
    """Move a payment to a new state. Idempotent: already there -> no-op.

    The UPDATE is conditional on the old status (optimistic concurrency): if
    another transaction moved the payment first, zero rows change and we raise
    instead of silently overwriting their work.
    """
    if p["status"] == to:
        return p
    check_transition(p["status"], to)
    row = conn.execute(
        """
        UPDATE payments
        SET status = %s, failure_reason = COALESCE(%s, failure_reason),
            version = version + 1, updated_at = now()
        WHERE id = %s AND status = %s
        RETURNING *
        """,
        (to.value, reason, p["id"], p["status"]),
    ).fetchone()
    if row is None:
        raise ConcurrentUpdate(f"payment {p['id']} changed underneath us")
    conn.execute(
        "INSERT INTO payment_events (payment_id, from_status, to_status, reason) VALUES (%s, %s, %s, %s)",
        (p["id"], p["status"], to.value, reason),
    )
    if to not in INTERNAL:
        outbox.enqueue(conn, f"payment.{to.value}", serialize(row))
    return row


# --- applying results (shared by API handlers, resolver and settlement) ----------

def apply_charge(conn: Connection, payment_id: UUID, charge: Charge) -> dict:
    """Bring our payment in line with what the processor says happened."""
    p = get_payment(conn, payment_id, for_update=True)
    if charge.status == "declined":
        return transition(conn, p, Status.FAILED, reason=charge.decline_code)

    if p["status"] in PENDING:
        p = transition(conn, p, Status.AUTHORIZED)
    if charge.status in ("captured", "refunded") and p["status"] == Status.AUTHORIZED:
        p = transition(conn, p, Status.CAPTURED)
        ledger.post_entry(
            conn, f"capture:{p['id']}",
            ledger.capture_lines(p["merchant_id"], p["amount_cents"], p["fee_cents"]),
            payment_id=p["id"], description="Card payment captured",
        )
    if charge.status == "voided" and p["status"] == Status.AUTHORIZED:
        p = transition(conn, p, Status.CANCELED)
    return p


def apply_refund(conn: Connection, payment_id: UUID) -> dict:
    p = get_payment(conn, payment_id, for_update=True)
    p = transition(conn, p, Status.REFUNDED)
    ledger.post_entry(
        conn, f"refund:{p['id']}",
        ledger.refund_lines(p["merchant_id"], p["amount_cents"], p["fee_cents"]),
        payment_id=p["id"], description="Full refund",
    )
    return p


def apply_settlement(conn: Connection, payment_id: UUID) -> dict:
    """Money for this payment reached our bank. Posted even if the payment was
    refunded after the processor settled it: the cash still moved."""
    p = get_payment(conn, payment_id, for_update=True)
    ledger.post_entry(
        conn, f"settle:{p['id']}", ledger.settle_lines(p["amount_cents"]),
        payment_id=p["id"], description="Processor settled funds to our bank",
    )
    if p["settled_at"] is None:
        p = conn.execute(
            "UPDATE payments SET settled_at = now(), updated_at = now() WHERE id = %s RETURNING *",
            (p["id"],),
        ).fetchone()
    if p["status"] == Status.CAPTURED:
        p = transition(conn, p, Status.SETTLED)
    return p


# --- helpers for handlers ----------------------------------------------------------

def _maybe_crash(settings: Settings) -> None:
    if settings.crash_rate and random.random() < settings.crash_rate:
        raise SimulatedCrash()


def _complete(pool: ConnectionPool, claimed: Claimed, code: int, body: dict) -> tuple[int, dict]:
    with transaction(pool) as conn:
        idempotency.complete(conn, claimed, code, body)
    return code, body


def _complete_with_payment(pool: ConnectionPool, claimed: Claimed, payment_id: UUID, code: int) -> tuple[int, dict]:
    with transaction(pool) as conn:
        p = get_payment(conn, payment_id)
        if p["status"] == Status.FAILED:
            code = 402
        body = serialize(p)
        idempotency.complete(conn, claimed, code, body)
    return code, body


def _timeout_response(pool: ConnectionPool, claimed: Claimed, payment_id: UUID) -> tuple[int, dict]:
    idempotency.release(pool, claimed)  # NOT stored: the next retry runs again
    return 503, error_body(
        "processor_timeout",
        "The processor did not respond. Retry with the same Idempotency-Key; you will not be charged twice.",
        payment_id=str(payment_id), retryable=True,
    )


# --- handlers ------------------------------------------------------------------------

def create_payment(pool: ConnectionPool, processor: FakeProcessor, settings: Settings,
                   claimed: Claimed, req) -> tuple[int, dict]:
    # Phase 1: create the payment, or reuse the one a previous attempt created.
    with transaction(pool) as conn:
        if claimed.resource_id is None:
            ledger.ensure_account(conn, ledger.merchant_account(req.merchant_id), "liability", req.currency)
            p = conn.execute(
                """
                INSERT INTO payments (id, merchant_id, amount_cents, fee_cents, currency, status)
                VALUES (%s, %s, %s, %s, %s, 'created')
                RETURNING *
                """,
                (uuid4(), req.merchant_id, req.amount_cents, compute_fee(req.amount_cents), req.currency),
            ).fetchone()
            idempotency.attach_resource(conn, claimed, p["id"])
        else:
            p = get_payment(conn, claimed.resource_id)

    if p["status"] not in PENDING:
        # A previous attempt (or the resolver) already finished the job.
        return _complete_with_payment(pool, claimed, p["id"], 201)

    # Phase 2: ask the processor. Safe to retry: it dedupes on our payment id.
    try:
        charge = call_with_retries(lambda: processor.authorize(p["id"], p["amount_cents"], req.capture))
    except ProcessorTimeout:
        with transaction(pool) as conn:
            locked = get_payment(conn, p["id"], for_update=True)
            if locked["status"] == Status.CREATED:
                transition(conn, locked, Status.UNKNOWN, reason="processor_timeout")
        return _timeout_response(pool, claimed, p["id"])

    _maybe_crash(settings)  # chaos: die after the card was charged, before we recorded it

    # Phase 3: record the outcome, the ledger entry, the event and the response atomically.
    with transaction(pool) as conn:
        p = apply_charge(conn, p["id"], charge)
        code = 402 if p["status"] == Status.FAILED else 201
        body = serialize(p)
        idempotency.complete(conn, claimed, code, body)
    return code, body


def capture_payment(pool: ConnectionPool, processor: FakeProcessor, settings: Settings,
                    claimed: Claimed, payment_id: UUID) -> tuple[int, dict]:
    with transaction(pool) as conn:
        p = get_payment(conn, payment_id)
    if p is None:
        return _complete(pool, claimed, 404, error_body("not_found", "No such payment."))
    if p["status"] in (Status.CAPTURED, Status.SETTLED, Status.REFUNDED):
        return _complete_with_payment(pool, claimed, payment_id, 200)
    if p["status"] != Status.AUTHORIZED:
        return _complete(pool, claimed, 409, error_body(
            "invalid_state", f"Cannot capture a payment in status '{p['status']}'."))

    try:
        charge = call_with_retries(lambda: processor.capture(payment_id))
    except ProcessorTimeout:
        return _timeout_response(pool, claimed, payment_id)
    except ProcessorError as e:
        return _complete(pool, claimed, 409, error_body("processor_rejected", str(e)))

    _maybe_crash(settings)

    with transaction(pool) as conn:
        p = apply_charge(conn, payment_id, charge)
        body = serialize(p)
        idempotency.complete(conn, claimed, 200, body)
    return 200, body


def refund_payment(pool: ConnectionPool, processor: FakeProcessor, settings: Settings,
                   claimed: Claimed, payment_id: UUID) -> tuple[int, dict]:
    with transaction(pool) as conn:
        p = get_payment(conn, payment_id)
    if p is None:
        return _complete(pool, claimed, 404, error_body("not_found", "No such payment."))
    if p["status"] == Status.REFUNDED:
        return _complete_with_payment(pool, claimed, payment_id, 200)
    if p["status"] not in (Status.CAPTURED, Status.SETTLED):
        return _complete(pool, claimed, 409, error_body(
            "invalid_state", f"Cannot refund a payment in status '{p['status']}'."))

    try:
        call_with_retries(lambda: processor.refund(payment_id))
    except ProcessorTimeout:
        return _timeout_response(pool, claimed, payment_id)
    except ProcessorError as e:
        return _complete(pool, claimed, 409, error_body("processor_rejected", str(e)))

    _maybe_crash(settings)

    with transaction(pool) as conn:
        p = apply_refund(conn, payment_id)
        body = serialize(p)
        idempotency.complete(conn, claimed, 200, body)
    return 200, body


def cancel_payment(pool: ConnectionPool, processor: FakeProcessor, settings: Settings,
                   claimed: Claimed, payment_id: UUID) -> tuple[int, dict]:
    with transaction(pool) as conn:
        p = get_payment(conn, payment_id)
    if p is None:
        return _complete(pool, claimed, 404, error_body("not_found", "No such payment."))
    if p["status"] == Status.CANCELED:
        return _complete_with_payment(pool, claimed, payment_id, 200)
    if p["status"] != Status.AUTHORIZED:
        return _complete(pool, claimed, 409, error_body(
            "invalid_state", f"Cannot cancel a payment in status '{p['status']}'."))

    try:
        charge = call_with_retries(lambda: processor.void(payment_id))
    except ProcessorTimeout:
        return _timeout_response(pool, claimed, payment_id)
    except ProcessorError as e:
        return _complete(pool, claimed, 409, error_body("processor_rejected", str(e)))

    _maybe_crash(settings)

    with transaction(pool) as conn:
        p = apply_charge(conn, payment_id, charge)
        body = serialize(p)
        idempotency.complete(conn, claimed, 200, body)
    return 200, body
