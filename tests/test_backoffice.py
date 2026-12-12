"""Settlement, the stuck-payment resolver, reconciliation and webhooks."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from app.webhooks import SIGNATURE_HEADER, deliver_pending, verify
from tests.conftest import balance


def test_clean_books_reconcile_with_zero_breaks(client, pay):
    pay(4000)
    pay(1002)                      # declined
    _, auth = pay(2500, capture=False)
    client.post(f"/payments/{auth['id']}/capture", headers={"Idempotency-Key": "cap"})
    client.post("/admin/settle")
    recon = client.post("/admin/reconcile").json()
    assert recon["breaks"] == 0, recon
    assert client.get("/admin/invariants").json()["ok"]


def test_settlement_moves_receivable_to_cash(client, pay):
    _, p = pay(4000)
    assert balance(client, "platform:processor_receivable") == 4000
    result = client.post("/admin/settle").json()
    assert result["applied"] == 1
    assert balance(client, "platform:processor_receivable") == 0
    assert balance(client, "platform:bank_cash") == 4000
    assert client.get(f"/payments/{p['id']}").json()["status"] == "settled"
    assert client.post("/admin/settle").json()["applied"] == 0  # re-running is harmless


def test_refund_after_settlement_leaves_us_owing_the_processor(client, pay):
    _, p = pay(4000)
    client.post("/admin/settle")
    r = client.post(f"/payments/{p['id']}/refund", headers={"Idempotency-Key": "r"})
    assert r.json()["status"] == "refunded"
    # The cash already arrived, then we refunded: the processor will claw it back.
    assert balance(client, "platform:processor_receivable") == -4000
    assert balance(client, "platform:bank_cash") == 4000
    assert client.post("/admin/reconcile").json()["breaks"] == 0


def test_resolver_fails_payments_the_processor_never_saw(client, processor):
    processor.failures.timeout_before_rate = 1.0
    r = client.post("/payments", json={"amount_cents": 4000, "merchant_id": "m_1"},
                    headers={"Idempotency-Key": "lost"})
    pid = r.json()["error"]["payment_id"]
    processor.failures.timeout_before_rate = 0.0
    result = client.post("/admin/resolve-stuck?older_than_s=0").json()
    assert result["failed"] == 1
    p = client.get(f"/payments/{pid}").json()
    assert p["status"] == "failed" and p["failure_reason"] == "processor_has_no_record"
    assert client.post("/admin/reconcile").json()["breaks"] == 0


def test_resolver_completes_payments_the_processor_did_charge(client, processor):
    processor.failures.timeout_after_rate = 1.0
    r = client.post("/payments", json={"amount_cents": 4000, "merchant_id": "m_1"},
                    headers={"Idempotency-Key": "charged"})
    pid = r.json()["error"]["payment_id"]
    processor.failures.timeout_after_rate = 0.0
    assert client.post("/admin/resolve-stuck?older_than_s=0").json()["resolved"] == 1
    assert client.get(f"/payments/{pid}").json()["status"] == "captured"
    assert balance(client, "merchant:m_1") == 3854


def test_reconciliation_catches_a_changed_processor_record(client, pay, db):
    _, p = pay(4000)
    with db.connection() as conn:
        conn.execute("UPDATE processor.charges SET amount_cents = 4001")
    recon = client.post("/admin/reconcile").json()
    assert recon["breaks_by_kind"] == {"amount_mismatch": 1}
    assert recon["sample"][0]["payment_id"] == p["id"]


# --- webhooks ------------------------------------------------------------------------

class _Receiver:
    def __init__(self, status: int):
        self.status, self.received = status, []
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.received.append((self.headers[SIGNATURE_HEADER], body))
                self.send_response(outer.status)
                self.end_headers()

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/hook"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


def outbox_statuses(db):
    with db.connection() as conn:
        return {r["status"]: r["n"] for r in
                conn.execute("SELECT status, count(*) AS n FROM outbox GROUP BY status").fetchall()}


def test_webhooks_are_signed_and_delivered(pay, db):
    pay(4000)  # emits payment.authorized + payment.captured
    rx = _Receiver(200)
    try:
        stats = deliver_pending(db, rx.url, "secret", max_attempts=3)
    finally:
        rx.close()
    assert stats["delivered"] == 2 and outbox_statuses(db) == {"delivered": 2}
    assert all(verify("secret", sig, body) for sig, body in rx.received)


def test_failed_webhooks_back_off_then_dead_letter(pay, db):
    pay(4000)
    rx = _Receiver(500)
    try:
        assert deliver_pending(db, rx.url, "s", max_attempts=2)["retrying"] == 2
        assert deliver_pending(db, rx.url, "s", max_attempts=2)["retrying"] == 0  # not due yet
        with db.connection() as conn:
            conn.execute("UPDATE outbox SET next_attempt_at = now()")
        assert deliver_pending(db, rx.url, "s", max_attempts=2)["dead"] == 2
    finally:
        rx.close()
    assert outbox_statuses(db) == {"dead": 2}
