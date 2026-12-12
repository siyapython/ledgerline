"""Idempotency keys: make "charge $40" safe to retry.

The client sends `Idempotency-Key: <uuid>` once per INTENDED action and reuses
it on every retry. The server guarantees the action happens at most once and
every retry gets the same answer.

Lifecycle of a key:

    begin()  ──► new key:              claim it (status in_progress, we hold the lock)
             ──► completed:            Replay the stored response; do no work
             ──► different body:       KeyReusedWithDifferentRequest (client bug, 422)
             ──► locked by someone:    KeyInProgress (409, client retries later)
             ──► lock is stale:        take over (the previous request probably crashed)

    handler runs. EVERY step it takes is itself idempotent, so a request that
    takes over a stale key can simply re-run the handler from the top.

    complete() ──► stores the response IN THE SAME TRANSACTION as the handler's
                   final state change. This is the key insight: if they committed
                   separately, a crash between them could double-charge.

    release()  ──► for retryable failures (processor timeout): unlock without
                   storing a response, so the next retry runs the handler again.

Each claim gets a fresh `lock_token`. complete() only succeeds if we still own
the lock, so two requests can never both "finish" the same key.
"""

import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Callable
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from app.db import transaction

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Claimed:
    scope: str
    key: str
    lock_token: UUID
    resource_id: UUID | None  # set if a previous attempt already created the resource


@dataclass(frozen=True)
class Replay:
    status_code: int
    body: dict


class KeyInProgress(Exception):
    pass


class KeyReusedWithDifferentRequest(Exception):
    pass


class LostLock(Exception):
    """Another request took over this key (we were too slow). Our work is rolled back."""


class SimulatedCrash(Exception):
    """Raised by chaos testing to mimic the process dying mid-request."""


def fingerprint(body: dict) -> str:
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def begin(pool: ConnectionPool, scope: str, key: str, body: dict, lock_timeout_s: float) -> Claimed | Replay:
    request_hash = fingerprint(body)
    token = uuid4()
    with transaction(pool) as conn:
        row = conn.execute(
            """
            INSERT INTO idempotency_keys (scope, key, request_hash, status, lock_token, locked_at)
            VALUES (%s, %s, %s, 'in_progress', %s, now())
            ON CONFLICT (scope, key) DO NOTHING
            RETURNING key
            """,
            (scope, key, request_hash, token),
        ).fetchone()
        if row is not None:
            return Claimed(scope, key, token, None)

        existing = conn.execute(
            """
            SELECT *, (locked_at IS NOT NULL
                       AND locked_at > now() - make_interval(secs => %s)) AS lock_is_fresh
            FROM idempotency_keys
            WHERE scope = %s AND key = %s
            FOR UPDATE
            """,
            (float(lock_timeout_s), scope, key),
        ).fetchone()

        if existing["request_hash"] != request_hash:
            raise KeyReusedWithDifferentRequest()
        if existing["status"] == "completed":
            return Replay(existing["response_code"], existing["response_body"])
        if existing["lock_is_fresh"]:
            raise KeyInProgress()

        # Stale or released lock: take over.
        conn.execute(
            """
            UPDATE idempotency_keys SET lock_token = %s, locked_at = now(), updated_at = now()
            WHERE scope = %s AND key = %s
            """,
            (token, scope, key),
        )
        return Claimed(scope, key, token, existing["resource_id"])


def attach_resource(conn: Connection, claimed: Claimed, resource_id: UUID) -> None:
    """Remember which resource this key created, in the same txn that creates it."""
    cur = conn.execute(
        """
        UPDATE idempotency_keys SET resource_id = %s, updated_at = now()
        WHERE scope = %s AND key = %s AND lock_token = %s
        """,
        (resource_id, claimed.scope, claimed.key, claimed.lock_token),
    )
    if cur.rowcount != 1:
        raise LostLock()


def complete(conn: Connection, claimed: Claimed, status_code: int, body: dict) -> None:
    """Store the final response. Call inside the handler's final transaction."""
    cur = conn.execute(
        """
        UPDATE idempotency_keys
        SET status = 'completed', response_code = %s, response_body = %s,
            locked_at = NULL, updated_at = now()
        WHERE scope = %s AND key = %s AND lock_token = %s AND status = 'in_progress'
        """,
        (status_code, Jsonb(body), claimed.scope, claimed.key, claimed.lock_token),
    )
    if cur.rowcount != 1:
        raise LostLock()


def release(pool: ConnectionPool, claimed: Claimed) -> None:
    with pool.connection() as conn:
        conn.execute(
            """
            UPDATE idempotency_keys SET locked_at = NULL, updated_at = now()
            WHERE scope = %s AND key = %s AND lock_token = %s AND status = 'in_progress'
            """,
            (claimed.scope, claimed.key, claimed.lock_token),
        )


def error_body(code: str, message: str, **extra) -> dict:
    return {"error": {"code": code, "message": message, **extra}}


def run(
    pool: ConnectionPool,
    scope: str,
    key: str | None,
    body: dict,
    lock_timeout_s: float,
    handler: Callable[[Claimed], tuple[int, dict]],
) -> tuple[int, dict, dict]:
    """Wrap a handler with idempotency. Returns (status_code, body, headers)."""
    if not key:
        return 400, error_body("missing_idempotency_key", "Send an Idempotency-Key header."), {}
    if len(key) > 255:
        return 400, error_body("invalid_idempotency_key", "Idempotency-Key must be at most 255 characters."), {}
    try:
        outcome = begin(pool, scope, key, body, lock_timeout_s)
    except KeyReusedWithDifferentRequest:
        return 422, error_body("idempotency_key_reused",
                               "This key was already used with a different request body."), {}
    except KeyInProgress:
        return 409, error_body("idempotency_key_in_use",
                               "A request with this key is in progress. Retry shortly."), {"Retry-After": "1"}

    if isinstance(outcome, Replay):
        return outcome.status_code, outcome.body, {"Idempotent-Replayed": "true"}

    try:
        status_code, resp = handler(outcome)
    except SimulatedCrash:
        # Mimic a dead process: leave the key locked. A retry gets 409 until the
        # lock goes stale, then takes over and safely re-runs the handler.
        return 500, error_body("simulated_crash", "Chaos: the server 'crashed' mid-request."), {}
    except LostLock:
        return 409, error_body("idempotency_key_in_use",
                               "Another request took over this key. Retry shortly."), {"Retry-After": "1"}
    except Exception:
        log.exception("unexpected error handling %s %s", scope, key)
        release(pool, outcome)
        return 500, error_body("internal_error", "Unexpected error. Safe to retry with the same key."), {}
    return status_code, resp, {}
