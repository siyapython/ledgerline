# Ledgerline

[![tests](https://github.com/siyapython/ledgerline/actions/workflows/tests.yml/badge.svg)](https://github.com/siyapython/ledgerline/actions/workflows/tests.yml)

A small payments processor that keeps its books correct while clients retry, the card processor times out, and the server crashes halfway through a request.

It's built around the problems payments infrastructure teams actually deal with: **idempotent APIs**, a **double-entry ledger**, a **payment state machine**, **unknown outcomes**, the **transactional outbox**, **signed webhooks with retries**, **settlement** and **reconciliation**. A chaos test fires thousands of concurrent, duplicated, retried requests while failures are injected, then proves that no money was created, lost, or charged twice.

```
              Idempotency-Key
 client ──────────────────────► FastAPI ──► payments service ──────────► fake card processor
                                   │               │   (idempotent calls,     (own records, own
                                   │               │    retried on timeout)    transactions; drops
                                   ▼               ▼                           responses on purpose)
                              ┌────────────── Postgres ───────────────┐
                              │ payments · payment_events (audit log) │
                              │ journal_entries · ledger_lines        │◄── settlement job
                              │ idempotency_keys · outbox             │◄── reconciliation job
                              └───────────────────────────────────────┘
                                                  │ outbox rows
                                                  ▼
                                worker ── signed webhooks, backoff ──► merchant's server
```

## Quick start

Requires Docker.

```bash
make up          # Postgres, API on :8000, worker, a webhook receiver on :9000
make test        # 38 tests against a real Postgres (also run in CI on every push)
make logs        # watch webhooks arrive
```

Interactive API docs: http://localhost:8000/docs

## Try it

```bash
# Charge $40.00. Run this twice: same response, one charge.
curl -s localhost:8000/payments \
  -H 'Idempotency-Key: order-123' -H 'Content-Type: application/json' \
  -d '{"amount_cents": 4000, "merchant_id": "m_coffee"}'

# Same key, different body -> 422
curl -s localhost:8000/payments \
  -H 'Idempotency-Key: order-123' -H 'Content-Type: application/json' \
  -d '{"amount_cents": 9999, "merchant_id": "m_coffee"}'

# A declined card: amounts ending in 02 cents always decline
curl -s localhost:8000/payments -H 'Idempotency-Key: order-124' \
  -H 'Content-Type: application/json' -d '{"amount_cents": 1002, "merchant_id": "m_coffee"}'

# Where did the money go?
curl -s localhost:8000/payments/<id>/ledger
curl -s localhost:8000/accounts/merchant:m_coffee/balance      # 3854 = 4000 - 2.9% - 30c
curl -s localhost:8000/accounts/platform:fee_revenue/balance   # 146

# End of day: settle, then reconcile against the processor
curl -s -X POST localhost:8000/admin/settle
curl -s -X POST localhost:8000/admin/reconcile                 # breaks: 0

# Corrupt the processor's records and watch reconciliation catch it
make break
curl -s -X POST localhost:8000/admin/reconcile                 # breaks: 1, amount_mismatch
```

## The chaos test

```bash
make reset && make chaos-up       # processor drops 10% of requests/responses, 3% declines,
                                  # server "crashes" after 2% of processor calls
make chaos N=10000 C=100
```

The script (standard library only) sends each payment with a unique idempotency key, fires 30% of them **twice concurrently**, retries every 409/500/503 with the same key, then captures, cancels and refunds a subset (also duplicated), settles, refunds some payments after settlement, and reconciles. It passes only if:

- every idempotency key maps to exactly one payment
- the run created exactly as many payments as it intended
- the ledger sums to zero and every journal entry balances
- reconciliation against the processor finds zero breaks

## Results

Chaos run on December 11, 2026, MacBook Air, Docker Desktop:

| Metric | Value |
|---|---|
| Logical payments | 10,000 |
| Concurrent clients | 100 |
| Requests sent twice concurrently | ~30% |
| Client retries (same idempotency key) | 7,409 |
| Concurrent duplicates held off by the idempotency lock (HTTP 409) | 7,136 |
| Simulated server crashes after charging (HTTP 500) | 265 |
| Processor timeouts surfaced to clients (HTTP 503) | 8 |
| Duplicate payments | 0 |
| Ledger total | 0 cents |
| Reconciliation breaks | 0 |
| Throughput | ~200 payments/s (10,000 created in 49 s) |

Full output: `results/chaos-10000.txt`.

## How it stays correct

| Problem | What Ledgerline does | Where |
|---|---|---|
| A client retries a charge | Idempotency key + request fingerprint; the stored response is committed **in the same transaction** as the payment's state change | `app/idempotency.py` |
| The processor times out | Every processor call is idempotent on our payment id, so retrying is safe. If it still times out, the payment goes to `unknown`, the key is released, and the client retries | `app/processor.py`, `app/payments.py` |
| The server dies mid-request | The key stays locked; after the lock goes stale, a retry takes over and re-runs the handler. Every step is idempotent, so re-running is safe | `app/idempotency.py` |
| Two requests race on one payment | `SELECT … FOR UPDATE` plus conditional `UPDATE … WHERE status = <old>` updates | `app/payments.py` |
| Money appears or vanishes | Double-entry ledger; the database rejects unbalanced entries at commit and forbids `UPDATE`/`DELETE` on ledger rows | `db/schema.sql`, `app/ledger.py` |
| A webhook is lost | Events are written to an outbox table in the same transaction as the state change; a worker delivers them with HMAC signatures, exponential backoff with jitter, and dead-lettering | `app/outbox.py`, `app/webhooks.py` |
| A client never retries an unknown payment | A resolver asks the processor what happened | `app/jobs.py` |
| The processor's records drift from ours | Daily reconciliation diffs both sides **and** checks our state machine against our own ledger | `app/jobs.py` |

### Payment states

```
created ──► authorized ──► captured ──► settled
   │            │              │           │
   │            └► canceled    └──────────►└► refunded
   ├► failed
   └► unknown ──► authorized | failed
```

### The ledger

Positive amounts are debits, negative amounts are credits, and every entry sums to zero.

| Event | Lines |
|---|---|
| Capture $40.00 | `processor_receivable +4000`, `merchant:m −3854`, `fee_revenue −146` |
| Settlement | `bank_cash +4000`, `processor_receivable −4000` |
| Full refund | exact reverse of the capture |

Balances are always derived from ledger lines, never stored. A refund after settlement leaves `processor_receivable` negative: we owe the processor the clawback.

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/payments` | `{amount_cents, merchant_id, currency?, capture?}`; requires `Idempotency-Key` |
| GET | `/payments/{id}` | |
| POST | `/payments/{id}/capture` · `/refund` · `/cancel` | require `Idempotency-Key` |
| GET | `/payments/{id}/events` | audit log of state changes |
| GET | `/payments/{id}/ledger` | journal entries for a payment |
| GET | `/accounts/{account_id}/balance` | derived from ledger lines |
| POST | `/admin/settle` · `/admin/reconcile` · `/admin/resolve-stuck` | back-office jobs |
| GET | `/admin/invariants` | ledger totals, counts by status |

## Layout

```
app/
  main.py           HTTP layer (thin)
  payments.py       create / capture / refund / cancel: the three-phase pattern
  idempotency.py    key claiming, takeover, stored responses
  ledger.py         double-entry posting, derived balances
  state_machine.py  legal transitions
  processor.py      fake external processor with failure injection
  outbox.py         transactional outbox
  webhooks.py       signing, verification, delivery, backoff
  jobs.py           settlement, resolver, reconciliation, invariants
db/schema.sql       tables + the database-level guarantees
workers/            outbox delivery + resolver loop
scripts/            chaos test, webhook receiver, break injector
tests/              pytest suite (real Postgres)
.github/workflows/  CI: runs the test suite on every push
```

## Deliberate simplifications

- One currency (USD) and full refunds only.
- The processor is simulated in the same Postgres, in a separate schema and separate transactions.
- The webhook worker holds row locks during HTTP calls. Simple and correct, but a slow receiver slows its batch; a lease-based design fixes that.
- Settlement reads every settled charge each run instead of per-day files.
- Admin endpoints have no authentication.

## Roadmap

- [ ] Partial refunds (track `refunded_cents`; enforce refunds ≤ captured under a row lock)
- [ ] Net refunds out of settlement payouts instead of a negative receivable
- [ ] Merchant payouts: move `merchant:*` balances to an external bank account
- [ ] Multi-currency, with a per-currency zero-sum check
- [ ] Lease-based outbox delivery; per-endpoint webhook subscriptions
- [ ] Cached balances with periodic snapshots, rebuildable from ledger lines
- [ ] Metrics (latency, retries, breaks) and a small dashboard
