"""End-to-end payment flows through the HTTP API."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from app import idempotency, payments
from app.schemas import CreatePaymentRequest
from tests.conftest import balance


def ledger_refs(client, payment_id):
    return sorted(e["ref"].split(":")[0] for e in client.get(f"/payments/{payment_id}/ledger").json())


def processor_charge_count(db):
    with db.connection() as conn:
        return conn.execute("SELECT count(*) AS n FROM processor.charges").fetchone()["n"]


# --- basics ---------------------------------------------------------------------------

def test_create_and_capture(client, pay):
    code, p = pay(4000, capture=True)
    assert code == 201 and p["status"] == "captured" and p["fee_cents"] == 146
    assert ledger_refs(client, p["id"]) == ["capture"]
    assert balance(client, "merchant:m_1") == 3854
    events = [e["to_status"] for e in client.get(f"/payments/{p['id']}/events").json()]
    assert events == ["authorized", "captured"]


def test_missing_idempotency_key_is_rejected(client):
    r = client.post("/payments", json={"amount_cents": 4000, "merchant_id": "m_1"})
    assert r.status_code == 400


def test_decline_moves_no_money(client, pay):
    code, p = pay(1002)  # amounts ending in 02 always decline
    assert code == 402 and p["status"] == "failed" and p["failure_reason"] == "insufficient_funds"
    assert ledger_refs(client, p["id"]) == []


def test_authorize_then_capture_later(client, pay):
    _, p = pay(2500, capture=False)
    assert p["status"] == "authorized" and ledger_refs(client, p["id"]) == []  # a hold moves no money
    r = client.post(f"/payments/{p['id']}/capture", headers={"Idempotency-Key": "cap-1"})
    assert r.status_code == 200 and r.json()["status"] == "captured"
    # Capturing again with a NEW key is still safe: state-level idempotency.
    r = client.post(f"/payments/{p['id']}/capture", headers={"Idempotency-Key": "cap-2"})
    assert r.status_code == 200
    assert ledger_refs(client, p["id"]) == ["capture"]


def test_cancel_authorized_payment(client, pay):
    _, p = pay(2500, capture=False)
    r = client.post(f"/payments/{p['id']}/cancel", headers={"Idempotency-Key": "c-1"})
    assert r.json()["status"] == "canceled"
    r = client.post(f"/payments/{p['id']}/capture", headers={"Idempotency-Key": "c-2"})
    assert r.status_code == 409


def test_refund_reverses_the_ledger(client, pay):
    _, p = pay(4000)
    r = client.post(f"/payments/{p['id']}/refund", headers={"Idempotency-Key": "r-1"})
    assert r.status_code == 200 and r.json()["status"] == "refunded"
    assert ledger_refs(client, p["id"]) == ["capture", "refund"]
    assert balance(client, "merchant:m_1") == 0
    assert balance(client, "platform:fee_revenue") == 0


def test_cannot_refund_an_uncaptured_payment(client, pay):
    _, p = pay(4000, capture=False)
    r = client.post(f"/payments/{p['id']}/refund", headers={"Idempotency-Key": "r-1"})
    assert r.status_code == 409


# --- idempotency ------------------------------------------------------------------------

def test_same_key_replays_the_same_response(client, pay, db):
    code1, p1 = pay(4000, key="k-1")
    r = client.post("/payments", json={"amount_cents": 4000, "merchant_id": "m_1", "capture": True},
                    headers={"Idempotency-Key": "k-1"})
    assert r.status_code == code1 and r.json() == p1
    assert r.headers.get("Idempotent-Replayed") == "true"
    assert processor_charge_count(db) == 1


def test_same_key_with_different_body_is_rejected(client, pay):
    pay(4000, key="k-1")
    r = client.post("/payments", json={"amount_cents": 9999, "merchant_id": "m_1"},
                    headers={"Idempotency-Key": "k-1"})
    assert r.status_code == 422


def test_concurrent_requests_with_same_key_create_one_payment(db, processor, settings):
    """20 threads send the same request at the same moment (a double-clicking user,
    times twenty). Exactly one payment and one processor charge must exist."""
    req = CreatePaymentRequest(amount_cents=4000, merchant_id="m_1")
    barrier = threading.Barrier(20)

    def attempt(_):
        barrier.wait()
        for _ in range(50):
            code, body, _ = idempotency.run(
                db, "POST /payments", "same-key", req.model_dump(), settings.idempotency_lock_timeout_s,
                lambda c: payments.create_payment(db, processor, settings, c, req))
            if code != 409:
                return code, body["id"]
            time.sleep(0.05)
        return None, None

    with ThreadPoolExecutor(20) as ex:
        results = list(ex.map(attempt, range(20)))
    assert {code for code, _ in results} == {201}
    assert len({pid for _, pid in results}) == 1
    assert processor_charge_count(db) == 1


# --- failures ----------------------------------------------------------------------------

def test_lost_response_then_retry_does_not_double_charge(client, processor, db):
    """The processor charges the card but every response is lost. We must not
    guess: report 503, then a retry with the same key finds the existing charge."""
    body = {"amount_cents": 4000, "merchant_id": "m_1", "capture": True}
    processor.failures.timeout_after_rate = 1.0
    r = client.post("/payments", json=body, headers={"Idempotency-Key": "k-timeout"})
    assert r.status_code == 503
    pid = r.json()["error"]["payment_id"]
    assert client.get(f"/payments/{pid}").json()["status"] == "unknown"
    assert processor_charge_count(db) == 1  # the processor DID charge

    processor.failures.timeout_after_rate = 0.0
    r = client.post("/payments", json=body, headers={"Idempotency-Key": "k-timeout"})
    assert r.status_code == 201 and r.json()["id"] == pid and r.json()["status"] == "captured"
    assert processor_charge_count(db) == 1
    assert ledger_refs(client, pid) == ["capture"]


def test_crash_after_charge_recovers_on_retry(client, settings, db):
    """The server dies right after the processor charged the card. The key stays
    locked (409) until it goes stale; then a retry takes over and finishes the job."""
    body = {"amount_cents": 4000, "merchant_id": "m_1", "capture": True}
    settings.crash_rate = 1.0
    settings.idempotency_lock_timeout_s = 0.3
    assert client.post("/payments", json=body, headers={"Idempotency-Key": "k-crash"}).status_code == 500
    assert client.post("/payments", json=body, headers={"Idempotency-Key": "k-crash"}).status_code == 409

    settings.crash_rate = 0.0
    time.sleep(0.4)
    r = client.post("/payments", json=body, headers={"Idempotency-Key": "k-crash"})
    assert r.status_code == 201 and r.json()["status"] == "captured"
    assert processor_charge_count(db) == 1
    assert ledger_refs(client, r.json()["id"]) == ["capture"]
