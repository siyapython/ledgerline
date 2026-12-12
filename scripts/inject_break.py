"""Corrupt one processor record on purpose, then watch reconciliation catch it.

    python scripts/inject_break.py           # changes one captured charge's amount by +1 cent
    curl -X POST localhost:8000/admin/reconcile

This is the demo for "why reconciliation exists": our code did nothing wrong,
the other side's records changed, and only a diff of the two catches it.
"""

import os
import sys

import psycopg

url = os.getenv("DATABASE_URL", "postgresql://ledgerline:ledgerline@localhost:5432/ledgerline")
with psycopg.connect(url, autocommit=True) as conn:
    row = conn.execute(
        """
        UPDATE processor.charges SET amount_cents = amount_cents + 1
        WHERE id = (SELECT id FROM processor.charges WHERE status = 'captured' ORDER BY created_at LIMIT 1)
        RETURNING merchant_ref, amount_cents
        """
    ).fetchone()
if row is None:
    print("No captured charges yet. Create a payment first.")
    sys.exit(1)
print(f"Processor now says payment {row[0]} was {row[1]} cents (1 cent more than ours).")
