"""Tests that need no database: state machine, fees, webhook signatures, backoff."""

import time

import pytest

from app.fees import compute_fee
from app.idempotency import fingerprint
from app.ledger import capture_lines, refund_lines, settle_lines
from app.state_machine import InvalidTransition, Status, can_transition, check_transition
from app.webhooks import backoff_seconds, sign, verify


# --- state machine --------------------------------------------------------------

def test_happy_path_is_allowed():
    path = [Status.CREATED, Status.AUTHORIZED, Status.CAPTURED, Status.SETTLED, Status.REFUNDED]
    for frm, to in zip(path, path[1:]):
        assert can_transition(frm, to)


def test_cannot_capture_without_authorizing():
    with pytest.raises(InvalidTransition):
        check_transition(Status.CREATED, Status.CAPTURED)


def test_unknown_can_only_resolve_to_a_processor_answer():
    assert can_transition(Status.UNKNOWN, Status.AUTHORIZED)
    assert can_transition(Status.UNKNOWN, Status.FAILED)
    assert not can_transition(Status.UNKNOWN, Status.CAPTURED)


@pytest.mark.parametrize("terminal", [Status.REFUNDED, Status.FAILED, Status.CANCELED])
def test_terminal_states_have_no_exits(terminal):
    assert not any(can_transition(terminal, s) for s in Status)


# --- money ------------------------------------------------------------------------

def test_fee_is_integer_cents():
    assert compute_fee(1000) == 59     # 29 + 30
    assert compute_fee(4000) == 146    # 116 + 30
    assert isinstance(compute_fee(12345), int)


def test_money_movements_balance():
    for lines in (capture_lines("m", 4000, 146), refund_lines("m", 4000, 146), settle_lines(4000)):
        assert sum(line.amount_cents for line in lines) == 0


def test_refund_is_exact_reverse_of_capture():
    cap = {line.account_id: line.amount_cents for line in capture_lines("m", 4000, 146)}
    ref = {line.account_id: line.amount_cents for line in refund_lines("m", 4000, 146)}
    assert all(cap[a] == -ref[a] for a in cap)


# --- idempotency fingerprint ---------------------------------------------------------

def test_fingerprint_ignores_key_order():
    assert fingerprint({"a": 1, "b": 2}) == fingerprint({"b": 2, "a": 1})
    assert fingerprint({"a": 1}) != fingerprint({"a": 2})


# --- webhooks ---------------------------------------------------------------------

def test_signature_round_trip():
    body = b'{"id":"evt_1"}'
    header = sign("secret", int(time.time()), body)
    assert verify("secret", header, body)


def test_signature_rejects_tampering_wrong_secret_and_replays():
    body = b'{"id":"evt_1"}'
    now = int(time.time())
    header = sign("secret", now, body)
    assert not verify("secret", header, b'{"id":"evt_2"}')
    assert not verify("other", header, body)
    assert not verify("secret", sign("secret", now - 3600, body), body)  # an hour old
    assert not verify("secret", "garbage", body)


def test_backoff_grows_and_is_capped():
    assert backoff_seconds(1) <= backoff_seconds(10)
    assert all(backoff_seconds(50) <= 3600 for _ in range(100))
    assert all(1.0 <= backoff_seconds(1) <= 4.0 for _ in range(100))  # 2*2^1 = 4, jittered to [2, 4]
