"""Webhook delivery from the outbox: signed, retried with backoff, dead-lettered.

Signature scheme (same idea as Stripe's):
    Ledgerline-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>

The timestamp is inside the signed data, so an attacker can't replay an old
event with a fresh timestamp. Receivers reject anything older than 5 minutes.

Note: this module only imports the standard library at the top, so the
webhook receiver script can reuse verify() without a database driver.
"""

import hashlib
import hmac
import json
import random
import time
import urllib.error
import urllib.request

SIGNATURE_HEADER = "Ledgerline-Signature"
EVENT_ID_HEADER = "Ledgerline-Event-Id"


def sign(secret: str, timestamp: int, body: bytes) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify(secret: str, header: str, body: bytes, tolerance_s: int = 300, now: float | None = None) -> bool:
    try:
        parts = dict(item.split("=", 1) for item in header.split(","))
        timestamp = int(parts["t"])
        received = parts["v1"]
    except (ValueError, KeyError):
        return False
    now = time.time() if now is None else now
    if abs(now - timestamp) > tolerance_s:
        return False
    expected = sign(secret, timestamp, body).split("v1=", 1)[1]
    return hmac.compare_digest(expected, received)  # constant time: no timing leaks


def backoff_seconds(attempts: int, base_s: float = 2.0, cap_s: float = 3600.0) -> float:
    """Exponential backoff with 'equal jitter': 2s, 4s, 8s ... capped at 1h,
    each randomized so that many failed deliveries don't all retry at once."""
    delay = min(cap_s, base_s * (2 ** attempts))
    return delay / 2 + random.random() * delay / 2


def _post(url: str, body: bytes, headers: dict, timeout_s: float) -> None:
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # raises on 4xx/5xx
        resp.read()


def deliver_pending(pool, url: str, secret: str, max_attempts: int,
                    batch_size: int = 20, timeout_s: float = 5.0) -> dict:
    """Deliver one batch of due events.

    FOR UPDATE SKIP LOCKED lets several workers run in parallel without
    delivering the same row at the same time.

    Tradeoff to know for interviews: we hold the row locks during the HTTP calls.
    Simple and correct, but one slow receiver slows the batch. Bigger systems
    claim rows first (status='sending', lease expiry), then deliver outside the txn.
    """
    delivered = failed = dead = 0
    with pool.connection() as conn:
        with conn.transaction():
            rows = conn.execute(
                """
                SELECT id, event_id, payload, attempts FROM outbox
                WHERE status = 'pending' AND next_attempt_at <= now()
                ORDER BY id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (batch_size,),
            ).fetchall()
            for row in rows:
                body = json.dumps(row["payload"], separators=(",", ":")).encode()
                headers = {
                    "Content-Type": "application/json",
                    SIGNATURE_HEADER: sign(secret, int(time.time()), body),
                    EVENT_ID_HEADER: str(row["event_id"]),
                }
                try:
                    _post(url, body, headers, timeout_s)
                except (urllib.error.URLError, OSError, TimeoutError) as e:
                    attempts = row["attempts"] + 1
                    if attempts >= max_attempts:
                        conn.execute(
                            "UPDATE outbox SET status = 'dead', attempts = %s, last_error = %s WHERE id = %s",
                            (attempts, str(e)[:500], row["id"]),
                        )
                        dead += 1
                    else:
                        conn.execute(
                            """
                            UPDATE outbox SET attempts = %s, last_error = %s,
                                   next_attempt_at = now() + make_interval(secs => %s)
                            WHERE id = %s
                            """,
                            (attempts, str(e)[:500], backoff_seconds(attempts), row["id"]),
                        )
                        failed += 1
                else:
                    conn.execute(
                        """
                        UPDATE outbox SET status = 'delivered', attempts = attempts + 1,
                               delivered_at = now(), last_error = NULL
                        WHERE id = %s
                        """,
                        (row["id"],),
                    )
                    delivered += 1
    return {"delivered": delivered, "retrying": failed, "dead": dead}
