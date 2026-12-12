"""Double-entry ledger.

Convention: positive amount = DEBIT, negative amount = CREDIT, and every
journal entry's lines sum to zero. The database enforces both the zero-sum rule
and immutability (see db/schema.sql), so a bug here can't corrupt the books.

Which side increases a balance depends on the account type:
  asset / expense        -> debit-normal  (balance = debits - credits)
  liability / revenue    -> credit-normal (balance = credits - debits)
"""

from dataclasses import dataclass
from uuid import UUID, uuid4

from psycopg import Connection

RECEIVABLE = "platform:processor_receivable"
BANK = "platform:bank_cash"
FEES = "platform:fee_revenue"

NORMAL_BALANCE = {"asset": "debit", "expense": "debit", "liability": "credit", "revenue": "credit"}


def merchant_account(merchant_id: str) -> str:
    return f"merchant:{merchant_id}"


@dataclass(frozen=True)
class Line:
    account_id: str
    amount_cents: int  # + debit, - credit


class UnbalancedEntry(ValueError):
    pass


def ensure_account(conn: Connection, account_id: str, type_: str, currency: str = "USD") -> None:
    conn.execute(
        "INSERT INTO accounts (id, type, currency) VALUES (%s, %s, %s) ON CONFLICT (id) DO NOTHING",
        (account_id, type_, currency),
    )


def post_entry(
    conn: Connection,
    ref: str,
    lines: list[Line],
    *,
    payment_id: UUID | None = None,
    description: str = "",
    currency: str = "USD",
) -> tuple[UUID, bool]:
    """Post a journal entry. Call inside a transaction.

    Idempotent on `ref`: posting the same ref twice returns the existing entry
    instead of moving money twice. Returns (entry_id, created).
    """
    if len(lines) < 2:
        raise UnbalancedEntry("an entry needs at least two lines")
    if any(line.amount_cents == 0 for line in lines):
        raise UnbalancedEntry("ledger lines cannot be zero")
    total = sum(line.amount_cents for line in lines)
    if total != 0:
        raise UnbalancedEntry(f"lines sum to {total}, expected 0")

    row = conn.execute(
        """
        INSERT INTO journal_entries (id, ref, payment_id, description)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (ref) DO NOTHING
        RETURNING id
        """,
        (uuid4(), ref, payment_id, description),
    ).fetchone()
    if row is None:
        existing = conn.execute("SELECT id FROM journal_entries WHERE ref = %s", (ref,)).fetchone()
        return existing["id"], False

    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ledger_lines (entry_id, account_id, amount_cents, currency) VALUES (%s, %s, %s, %s)",
            [(row["id"], line.account_id, line.amount_cents, currency) for line in lines],
        )
    return row["id"], True


def balance(conn: Connection, account_id: str) -> dict | None:
    """Balances are DERIVED from ledger lines, never stored."""
    row = conn.execute(
        """
        SELECT a.id, a.type, a.currency, COALESCE(SUM(l.amount_cents), 0)::BIGINT AS net
        FROM accounts a LEFT JOIN ledger_lines l ON l.account_id = a.id
        WHERE a.id = %s
        GROUP BY a.id
        """,
        (account_id,),
    ).fetchone()
    if row is None:
        return None
    normal = NORMAL_BALANCE[row["type"]]
    return {
        "account_id": row["id"],
        "type": row["type"],
        "normal_balance": normal,
        "balance_cents": row["net"] if normal == "debit" else -row["net"],
        "debits_minus_credits_cents": row["net"],
        "currency": row["currency"],
    }


def entries_for_payment(conn: Connection, payment_id: UUID) -> list[dict]:
    rows = conn.execute(
        """
        SELECT je.id, je.ref, je.description, je.created_at, l.account_id, l.amount_cents
        FROM journal_entries je JOIN ledger_lines l ON l.entry_id = je.id
        WHERE je.payment_id = %s
        ORDER BY je.created_at, je.id, l.id
        """,
        (payment_id,),
    ).fetchall()
    entries: dict[UUID, dict] = {}
    for r in rows:
        e = entries.setdefault(
            r["id"],
            {"id": str(r["id"]), "ref": r["ref"], "description": r["description"],
             "created_at": r["created_at"].isoformat(), "lines": []},
        )
        e["lines"].append({"account_id": r["account_id"], "amount_cents": r["amount_cents"]})
    return list(entries.values())


# --- The three money movements Ledgerline knows about -----------------------

def capture_lines(merchant_id: str, amount_cents: int, fee_cents: int) -> list[Line]:
    """Card captured: the processor now owes us the full amount; we owe the
    merchant the amount minus our fee; the fee is our revenue."""
    return [
        Line(RECEIVABLE, amount_cents),                                  # debit asset
        Line(merchant_account(merchant_id), -(amount_cents - fee_cents)),  # credit liability
        Line(FEES, -fee_cents),                                          # credit revenue
    ]


def refund_lines(merchant_id: str, amount_cents: int, fee_cents: int) -> list[Line]:
    """Full refund: the exact reverse of the capture (we return our fee too)."""
    return [Line(line.account_id, -line.amount_cents)
            for line in capture_lines(merchant_id, amount_cents, fee_cents)]


def settle_lines(amount_cents: int) -> list[Line]:
    """Processor paid out: cash arrives in our bank, receivable goes down."""
    return [Line(BANK, amount_cents), Line(RECEIVABLE, -amount_cents)]
