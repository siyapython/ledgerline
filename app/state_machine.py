"""The payment state machine.

    created ──► authorized ──► captured ──► settled
       │            │              │           │
       │            └► canceled    └──────────►└► refunded
       ├► failed
       └► unknown ──► authorized | failed

`unknown` means: we asked the processor and never heard back. We must NOT
guess. Either the client retries (safe, because the processor call is
idempotent) or the resolver worker asks the processor what happened.
"""

from enum import StrEnum


class Status(StrEnum):
    CREATED = "created"
    UNKNOWN = "unknown"
    AUTHORIZED = "authorized"
    CAPTURED = "captured"
    SETTLED = "settled"
    REFUNDED = "refunded"
    FAILED = "failed"
    CANCELED = "canceled"


ALLOWED: dict[Status, frozenset[Status]] = {
    Status.CREATED: frozenset({Status.AUTHORIZED, Status.FAILED, Status.UNKNOWN}),
    Status.UNKNOWN: frozenset({Status.AUTHORIZED, Status.FAILED}),
    Status.AUTHORIZED: frozenset({Status.CAPTURED, Status.CANCELED}),
    Status.CAPTURED: frozenset({Status.SETTLED, Status.REFUNDED}),
    Status.SETTLED: frozenset({Status.REFUNDED}),
    Status.REFUNDED: frozenset(),
    Status.FAILED: frozenset(),
    Status.CANCELED: frozenset(),
}

# States where we haven't heard a final answer from the processor yet.
PENDING = frozenset({Status.CREATED, Status.UNKNOWN})
# States where money was captured, so a capture ledger entry must exist.
MONEY_CAPTURED = frozenset({Status.CAPTURED, Status.SETTLED, Status.REFUNDED})
# Internal bookkeeping states that customers don't get webhooks for.
INTERNAL = frozenset({Status.CREATED, Status.UNKNOWN})


class InvalidTransition(Exception):
    def __init__(self, frm: str, to: str):
        super().__init__(f"illegal payment transition {frm} -> {to}")
        self.frm, self.to = frm, to


def can_transition(frm: str, to: str) -> bool:
    return Status(to) in ALLOWED[Status(frm)]


def check_transition(frm: str, to: str) -> None:
    if not can_transition(frm, to):
        raise InvalidTransition(frm, to)
