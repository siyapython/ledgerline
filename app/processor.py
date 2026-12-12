"""A fake external card processor, with failure injection.

It keeps its own records in the `processor` schema, written in ITS OWN
transactions, separate from ours: exactly like a third party across a network.
Our code must never assume its writes and ours commit together.

Two properties make it realistic enough to learn from:

1. Every write is idempotent on `merchant_ref` (our payment id). Calling
   authorize() twice for the same payment returns the same charge. This is what
   makes it SAFE for us to retry after a timeout.

2. It fails in the ways real processors fail (see FailureConfig):
     - declines              (a definite "no")
     - timeout BEFORE work   (it never saw the request)
     - timeout AFTER work    (it charged the card, but we never got the answer)
   From our side, both timeouts look identical. That's the whole point.

Test cards: any amount ending in 02 cents (e.g. 1002) is always declined with
'insufficient_funds', like Stripe's test card numbers.
"""

import random
import secrets
import time
from dataclasses import dataclass
from uuid import UUID

from psycopg_pool import ConnectionPool

from app.config import FailureConfig
from app.db import transaction


class ProcessorTimeout(Exception):
    """We don't know whether the processor did the work."""


class ProcessorError(Exception):
    """The processor answered, and the answer is 'no' (e.g. invalid state)."""


class ProcessorNotFound(ProcessorError):
    pass


@dataclass(frozen=True)
class Charge:
    id: str
    merchant_ref: UUID
    amount_cents: int
    status: str            # authorized | captured | declined | refunded | voided
    decline_code: str | None
    settled: bool

    @classmethod
    def from_row(cls, row: dict) -> "Charge":
        return cls(
            id=row["id"],
            merchant_ref=row["merchant_ref"],
            amount_cents=row["amount_cents"],
            status=row["status"],
            decline_code=row["decline_code"],
            settled=row["settled"],
        )


class FakeProcessor:
    def __init__(self, pool: ConnectionPool, failures: FailureConfig | None = None, seed: int | None = None):
        self.pool = pool
        self.failures = failures or FailureConfig()
        self._rng = random.Random(seed)

    # --- failure injection ---------------------------------------------------

    def _network_in(self) -> None:
        f = self.failures
        if f.latency_ms:
            time.sleep(self._rng.random() * f.latency_ms / 1000)
        if self._rng.random() < f.timeout_before_rate:
            raise ProcessorTimeout("timed out before the processor received the request")

    def _network_out(self) -> None:
        if self._rng.random() < self.failures.timeout_after_rate:
            raise ProcessorTimeout("timed out waiting for the processor's response")

    # --- card operations -----------------------------------------------------

    def authorize(self, merchant_ref: UUID, amount_cents: int, capture: bool) -> Charge:
        """Authorize (and optionally capture) a card payment. Idempotent on merchant_ref."""
        self._network_in()
        if amount_cents % 100 == 2:
            status, code = "declined", "insufficient_funds"
        elif self._rng.random() < self.failures.decline_rate:
            status, code = "declined", "card_declined"
        else:
            status, code = ("captured" if capture else "authorized"), None

        with transaction(self.pool) as conn:
            row = conn.execute(
                """
                INSERT INTO processor.charges (id, merchant_ref, amount_cents, status, decline_code)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (merchant_ref) DO NOTHING
                RETURNING *
                """,
                (f"ch_{secrets.token_hex(12)}", merchant_ref, amount_cents, status, code),
            ).fetchone()
            if row is None:  # we've seen this payment before: return the original result
                row = conn.execute(
                    "SELECT * FROM processor.charges WHERE merchant_ref = %s", (merchant_ref,)
                ).fetchone()
        self._network_out()
        return Charge.from_row(row)

    def capture(self, merchant_ref: UUID) -> Charge:
        return self._move(merchant_ref, frm="authorized", to="captured")

    def refund(self, merchant_ref: UUID) -> Charge:
        return self._move(merchant_ref, frm="captured", to="refunded")

    def void(self, merchant_ref: UUID) -> Charge:
        return self._move(merchant_ref, frm="authorized", to="voided")

    def _move(self, merchant_ref: UUID, frm: str, to: str) -> Charge:
        """Idempotent state change: if it's already in `to`, just return it."""
        self._network_in()
        with transaction(self.pool) as conn:
            row = conn.execute(
                """
                UPDATE processor.charges SET status = %s, updated_at = now()
                WHERE merchant_ref = %s AND status = %s
                RETURNING *
                """,
                (to, merchant_ref, frm),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    "SELECT * FROM processor.charges WHERE merchant_ref = %s", (merchant_ref,)
                ).fetchone()
                if row is None:
                    raise ProcessorNotFound(f"no charge for {merchant_ref}")
                if row["status"] != to:
                    raise ProcessorError(f"cannot move charge from {row['status']} to {to}")
        self._network_out()
        return Charge.from_row(row)

    def get(self, merchant_ref: UUID) -> Charge | None:
        """Look up what happened. This is how we resolve 'unknown' payments."""
        self._network_in()
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT * FROM processor.charges WHERE merchant_ref = %s", (merchant_ref,)
            ).fetchone()
        return Charge.from_row(row) if row else None

    # --- settlement & reporting (batch jobs: no failure injection) -------------

    def close_settlement_batch(self) -> int:
        """End of day: the processor pays out everything captured and unsettled."""
        with transaction(self.pool) as conn:
            cur = conn.execute(
                """
                UPDATE processor.charges SET settled = true, settled_at = now(), updated_at = now()
                WHERE status = 'captured' AND NOT settled
                """
            )
            return cur.rowcount

    def settled_charges(self) -> list[Charge]:
        """The 'settlement file'. Real ones are per-day files; this returns all of them."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM processor.charges WHERE settled ORDER BY settled_at, id"
            ).fetchall()
        return [Charge.from_row(r) for r in rows]

    def all_charges(self) -> list[Charge]:
        """Full activity report, used for reconciliation."""
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT * FROM processor.charges").fetchall()
        return [Charge.from_row(r) for r in rows]


def call_with_retries(fn, attempts: int = 3, base_delay_s: float = 0.05):
    """Retry ONLY timeouts, and only because every processor call is idempotent.

    Never retry a non-idempotent call blindly: that's how people get charged twice.
    """
    for attempt in range(attempts):
        try:
            return fn()
        except ProcessorTimeout:
            if attempt == attempts - 1:
                raise
            time.sleep(base_delay_s * (2 ** attempt) * (0.5 + random.random() / 2))
