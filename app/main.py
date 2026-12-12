"""HTTP API.

Endpoints are thin: they validate input, wrap the handler with idempotency,
and turn (status, body, headers) into a response. The real logic lives in
app/payments.py and app/jobs.py.

Endpoints are plain `def` (not `async def`) on purpose: the database driver is
synchronous, and FastAPI runs sync endpoints in a thread pool.
"""

import logging
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, Query
from fastapi.responses import JSONResponse
from psycopg_pool import ConnectionPool

from app import idempotency, jobs, ledger, payments
from app.config import Settings, load_settings
from app.db import make_pool
from app.idempotency import error_body
from app.processor import FakeProcessor
from app.schemas import CreatePaymentRequest

IdempotencyKey = Annotated[str | None, Header(alias="Idempotency-Key")]


def create_app(settings: Settings | None = None, pool: ConnectionPool | None = None,
               processor: FakeProcessor | None = None) -> FastAPI:
    settings = settings or load_settings()
    owns_pool = pool is None
    pool = pool or make_pool(settings.database_url)
    processor = processor or FakeProcessor(pool, settings.processor_failures)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        if owns_pool:
            pool.close()

    app = FastAPI(title="Ledgerline", version="0.1.0", lifespan=lifespan,
                  description="A small payments processor that stays correct under retries, timeouts and crashes.")
    app.state.settings, app.state.pool, app.state.processor = settings, pool, processor

    def respond(result: tuple[int, dict, dict]) -> JSONResponse:
        status_code, body, headers = result
        return JSONResponse(body, status_code=status_code, headers=headers)

    def idempotent(scope: str, key: str | None, body: dict, handler) -> JSONResponse:
        return respond(idempotency.run(pool, scope, key, body, settings.idempotency_lock_timeout_s, handler))

    # --- payments --------------------------------------------------------------

    @app.post("/payments", status_code=201)
    def create_payment(req: CreatePaymentRequest, idempotency_key: IdempotencyKey = None):
        return idempotent("POST /payments", idempotency_key, req.model_dump(),
                          lambda c: payments.create_payment(pool, processor, settings, c, req))

    @app.get("/payments/{payment_id}")
    def get_payment(payment_id: UUID):
        with pool.connection() as conn:
            p = payments.get_payment(conn, payment_id)
        if p is None:
            return JSONResponse(error_body("not_found", "No such payment."), status_code=404)
        return payments.serialize(p)

    @app.post("/payments/{payment_id}/capture")
    def capture(payment_id: UUID, idempotency_key: IdempotencyKey = None):
        return idempotent(f"POST /payments/{payment_id}/capture", idempotency_key, {},
                          lambda c: payments.capture_payment(pool, processor, settings, c, payment_id))

    @app.post("/payments/{payment_id}/refund")
    def refund(payment_id: UUID, idempotency_key: IdempotencyKey = None):
        return idempotent(f"POST /payments/{payment_id}/refund", idempotency_key, {},
                          lambda c: payments.refund_payment(pool, processor, settings, c, payment_id))

    @app.post("/payments/{payment_id}/cancel")
    def cancel(payment_id: UUID, idempotency_key: IdempotencyKey = None):
        return idempotent(f"POST /payments/{payment_id}/cancel", idempotency_key, {},
                          lambda c: payments.cancel_payment(pool, processor, settings, c, payment_id))

    @app.get("/payments/{payment_id}/events")
    def payment_events(payment_id: UUID):
        with pool.connection() as conn:
            rows = conn.execute(
                "SELECT from_status, to_status, reason, created_at FROM payment_events "
                "WHERE payment_id = %s ORDER BY id",
                (payment_id,),
            ).fetchall()
        return [{**r, "created_at": r["created_at"].isoformat()} for r in rows]

    @app.get("/payments/{payment_id}/ledger")
    def payment_ledger(payment_id: UUID):
        with pool.connection() as conn:
            return ledger.entries_for_payment(conn, payment_id)

    # --- ledger ----------------------------------------------------------------

    @app.get("/accounts/{account_id}/balance")
    def account_balance(account_id: str):
        with pool.connection() as conn:
            b = ledger.balance(conn, account_id)
        if b is None:
            return JSONResponse(error_body("not_found", "No such account."), status_code=404)
        return b

    # --- operations ------------------------------------------------------------

    @app.post("/admin/settle")
    def settle():
        return jobs.run_settlement(pool, processor)

    @app.post("/admin/resolve-stuck")
    def resolve_stuck(older_than_s: Annotated[float | None, Query(ge=0)] = None):
        threshold = settings.stuck_after_s if older_than_s is None else older_than_s
        return jobs.resolve_stuck(pool, processor, threshold)

    @app.post("/admin/reconcile")
    def reconcile():
        return jobs.run_reconciliation(pool, processor, settings.stuck_after_s)

    @app.get("/admin/invariants")
    def invariants():
        return jobs.check_invariants(pool)

    @app.get("/health")
    def health():
        with pool.connection() as conn:
            conn.execute("SELECT 1")
        return {"ok": True}

    return app


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
