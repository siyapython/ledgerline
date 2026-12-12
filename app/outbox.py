"""Transactional outbox.

The problem: we commit a state change, then want to tell the world (webhook).
If we crash in between, the event is lost. If we send first and the commit
fails, we announced something that never happened.

The fix: write the event into the `outbox` table IN THE SAME TRANSACTION as the
state change. A separate worker (app/webhooks.py) delivers it later, at least
once. Consumers dedupe on the event id.
"""

from datetime import datetime, timezone
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb


def enqueue(conn: Connection, event_type: str, data: dict) -> UUID:
    event_id = uuid4()
    payload = {
        "id": str(event_id),
        "type": event_type,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    conn.execute(
        "INSERT INTO outbox (event_id, event_type, payload) VALUES (%s, %s, %s)",
        (event_id, event_type, Jsonb(payload)),
    )
    return event_id
