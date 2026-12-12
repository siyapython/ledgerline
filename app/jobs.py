"""Background jobs: settlement, stuck-payment resolver, reconciliation, invariants.

All of them are safe to run repeatedly and concurrently with live traffic.
"""

from datetime import datetime, timezone

from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from app import ledger
from app.db import transaction
from app.payments import apply_charge, apply_settlement, get_payment, transition
from app.processor import FakeProcessor, ProcessorTimeout
from app.state_machine import MONEY_CAPTURED, PENDING, Status


# --- Settlement --------------------------------------------------------------------

def run_settlement(pool: ConnectionPool, processor: FakeProcessor) -> dict:
    """1) The processor closes its daily batch and 'pays' us.
    2) We read its settlement file and post cash for every line we haven't yet.

    Step 2 is idempotent (settle:<payment_id> ledger refs), so if we crash halfway
    we just run it again.
    """
    closed = processor.close_settlement_batch()
    applied = skipped = 0
    for charge in processor.settled_charges():
        with transaction(pool) as conn:
            p = get_payment(conn, charge.merchant_ref, for_update=True)
            if p is None or p["settled_at"] is not None or p["amount_cents"] != charge.amount_cents:
                skipped += 1  # already applied, or a mismatch that reconciliation will report
                continue
            apply_settlement(conn, p["id"])
            applied += 1
    return {"closed_at_processor": closed, "applied": applied, "skipped": skipped}


# --- Resolver for payments stuck in created/unknown --------------------------------------

def resolve_stuck(pool: ConnectionPool, processor: FakeProcessor, older_than_s: float) -> dict:
    """Ask the processor what really happened to payments we never got an answer for.

    Known race, on purpose: if a client request is STILL in flight when we decide a
    payment is 'failed', and its processor call lands afterwards, our records and
    the processor's disagree. That's why `stuck_after_s` should be much longer than
    any request, and why reconciliation exists: it reports that exact break.
    """
    with pool.connection() as conn:
        rows = conn.execute(
            """
            SELECT id FROM payments
            WHERE status IN ('created', 'unknown')
              AND updated_at < now() - make_interval(secs => %s)
            ORDER BY updated_at
            LIMIT 500
            """,
            (float(older_than_s),),
        ).fetchall()

    resolved = failed = still_unknown = 0
    for row in rows:
        try:
            charge = processor.get(row["id"])
        except ProcessorTimeout:
            still_unknown += 1
            continue
        with transaction(pool) as conn:
            p = get_payment(conn, row["id"], for_update=True)
            if p["status"] not in PENDING:
                continue  # a client retry beat us to it
            if charge is None:
                transition(conn, p, Status.FAILED, reason="processor_has_no_record")
                failed += 1
            else:
                apply_charge(conn, p["id"], charge)
                resolved += 1
    return {"checked": len(rows), "resolved": resolved, "failed": failed, "still_unknown": still_unknown}


# --- Reconciliation ------------------------------------------------------------------

# What the processor's status should be for each of our statuses.
EXPECTED_PROCESSOR_STATUS: dict[str, set] = {
    "authorized": {"authorized"},
    "captured": {"captured"},
    "settled": {"captured"},          # processor keeps 'captured' + a settled flag
    "refunded": {"refunded"},
    "failed": {"declined", None},     # declined, or the request never reached them
    "canceled": {"voided"},
}


def run_reconciliation(pool: ConnectionPool, processor: FakeProcessor, stuck_after_s: float) -> dict:
    """Compare our books against the processor's records AND against our own ledger.

    Every disagreement becomes a 'break' that a human (you) investigates.
    """
    theirs = {c.merchant_ref: c for c in processor.all_charges()}
    with pool.connection() as conn:
        ours = conn.execute("SELECT * FROM payments").fetchall()
        entry_counts = {
            r["payment_id"]: r
            for r in conn.execute(
                """
                SELECT payment_id,
                       count(*) FILTER (WHERE ref LIKE 'capture:%%') AS captures,
                       count(*) FILTER (WHERE ref LIKE 'refund:%%')  AS refunds,
                       count(*) FILTER (WHERE ref LIKE 'settle:%%')  AS settles
                FROM journal_entries WHERE payment_id IS NOT NULL
                GROUP BY payment_id
                """
            ).fetchall()
        }

    now = datetime.now(timezone.utc)
    breaks: list[dict] = []

    def brk(payment_id, kind, **detail):
        breaks.append({"payment_id": payment_id, "kind": kind, "detail": detail})

    for p in ours:
        charge = theirs.pop(p["id"], None)
        status = p["status"]

        # 1. Our record vs the processor's record
        if status in PENDING:
            if (now - p["updated_at"]).total_seconds() > stuck_after_s:
                brk(p["id"], "stuck_payment", ours=status, theirs=charge.status if charge else None)
        else:
            their_status = charge.status if charge else None
            if their_status not in EXPECTED_PROCESSOR_STATUS[status]:
                brk(p["id"], "status_mismatch", ours=status, theirs=their_status)
            elif charge and charge.amount_cents != p["amount_cents"]:
                brk(p["id"], "amount_mismatch", ours=p["amount_cents"], theirs=charge.amount_cents)
            elif charge and status != "failed" and charge.settled != (p["settled_at"] is not None):
                brk(p["id"], "settlement_mismatch",
                    ours_settled=p["settled_at"] is not None, theirs_settled=charge.settled)

        # 2. Our state machine vs our own ledger
        counts = entry_counts.get(p["id"], {"captures": 0, "refunds": 0, "settles": 0})
        expected = {
            "captures": 1 if status in MONEY_CAPTURED else 0,
            "refunds": 1 if status == Status.REFUNDED else 0,
            "settles": 1 if p["settled_at"] is not None else 0,
        }
        actual = {k: counts[k] for k in expected}
        if actual != expected:
            brk(p["id"], "ledger_mismatch", status=status, expected=expected, actual=actual)

    # 3. Charges the processor has that we've never heard of
    for ref, charge in theirs.items():
        brk(ref, "missing_internally", theirs=charge.status, amount_cents=charge.amount_cents)

    with transaction(pool) as conn:
        run = conn.execute(
            "INSERT INTO recon_runs (checked, break_count) VALUES (%s, %s) RETURNING id",
            (len(ours), len(breaks)),
        ).fetchone()
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO recon_breaks (run_id, payment_id, kind, detail) VALUES (%s, %s, %s, %s)",
                [(run["id"], b["payment_id"], b["kind"], Jsonb(b["detail"])) for b in breaks],
            )

    by_kind: dict[str, int] = {}
    for b in breaks:
        by_kind[b["kind"]] = by_kind.get(b["kind"], 0) + 1
    return {
        "run_id": run["id"],
        "payments_checked": len(ours),
        "breaks": len(breaks),
        "breaks_by_kind": by_kind,
        "sample": [{**b, "payment_id": str(b["payment_id"])} for b in breaks[:20]],
    }


# --- Invariants --------------------------------------------------------------------

def check_invariants(pool: ConnectionPool) -> dict:
    """Properties that must ALWAYS hold. The chaos test asserts these."""
    with pool.connection() as conn:
        total = conn.execute("SELECT COALESCE(SUM(amount_cents), 0)::BIGINT AS s FROM ledger_lines").fetchone()["s"]
        unbalanced = conn.execute(
            """
            SELECT count(*) AS n FROM (
                SELECT entry_id FROM ledger_lines GROUP BY entry_id HAVING SUM(amount_cents) <> 0
            ) x
            """
        ).fetchone()["n"]
        statuses = {
            r["status"]: r["n"]
            for r in conn.execute("SELECT status, count(*) AS n FROM payments GROUP BY status").fetchall()
        }
        processor_charges = conn.execute("SELECT count(*) AS n FROM processor.charges").fetchone()["n"]
        outbox_stats = {
            r["status"]: r["n"]
            for r in conn.execute("SELECT status, count(*) AS n FROM outbox GROUP BY status").fetchall()
        }
        balances = {
            acct: ledger.balance(conn, acct)["balance_cents"]
            for acct in (ledger.RECEIVABLE, ledger.BANK, ledger.FEES)
        }
    checks = {
        "ledger_sums_to_zero": total == 0,
        "no_unbalanced_entries": unbalanced == 0,
    }
    return {
        "ok": all(checks.values()),
        "checks": checks,
        "ledger_total_cents": total,
        "unbalanced_entries": unbalanced,
        "payments_by_status": statuses,
        "payments_total": sum(statuses.values()),
        "processor_charges": processor_charges,
        "outbox": outbox_stats,
        "platform_balances_cents": balances,
    }
