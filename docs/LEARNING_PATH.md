# Learning path: owning this codebase

The goal is to be able to explain every line of this code, under questioning, from memory. Interviewers will push on it. The **[P§n]** tags point to sections of the Payments Infrastructure Primer.

Rule for every module: read it, close it, then explain out loud what it does and **what breaks if you delete each line**. If you can't, reread it. Once you can, rewrite one function from scratch without looking.

## Week 1 (by Dec 13): ledger + state machine

1. `db/schema.sql`: read the ledger tables and both triggers. [P§3]
2. `app/ledger.py`, `app/fees.py`, `app/state_machine.py`.
3. `tests/test_pure.py`, `tests/test_ledger.py`. Run `make test`.
4. Exercise: in `psql` (`make psql`), post a balanced entry by hand, then try an unbalanced one and an `UPDATE`. Watch the database refuse.
5. Exercise: add a test that a refund on a settled payment leaves `processor_receivable` at −amount. Work it out on paper first.

Explain without notes:
- [ ] Why are balances derived instead of stored?
- [ ] Why is the zero-sum trigger `DEFERRABLE INITIALLY DEFERRED`?
- [ ] Why integer cents? What does `(amount * 290 + 5000) // 10000` do?
- [ ] Why does the merchant account have a negative raw sum but a positive balance?

## Week 2 (by Dec 20): idempotency + the three-phase pattern

1. `app/idempotency.py`: every branch of `begin()`. [P§4a]
2. `app/processor.py`: why every call is idempotent on `merchant_ref`. [P§4b–c]
3. `app/payments.py`: `create_payment` phase by phase.
4. `tests/test_payments_api.py`, especially the timeout, crash and concurrency tests.
5. Exercise: delete `idempotency.complete(...)` from phase 3 and move it into its own transaction after. Write the failure scenario in a sentence, then put it back.
6. Exercise: add `GET /payments?merchant_id=` with pagination.

Explain without notes:
- [ ] Why is there no DB transaction around the processor call?
- [ ] What's the difference between `timeout_before` and `timeout_after`, and why can't our code tell them apart?
- [ ] What is `lock_token` for? Describe the bug it prevents.
- [ ] Why does a 503 release the key, while a 402 decline is stored?
- [ ] Optimistic vs pessimistic locking: where is each used here, and why both?

## Week 3 (by Dec 27): outbox, webhooks, resolver

1. `app/outbox.py`, `app/webhooks.py`, `workers/run_worker.py`. [P§4d–e]
2. `resolve_stuck` in `app/jobs.py`, including the known race in its docstring.
3. Run `make up`, then `make logs`, and create payments. Set `RECEIVER_FAIL_RATE` to 0.5 and watch the retries.
4. Exercise: implement lease-based delivery (claim rows with `status='sending'` and a lease expiry, then deliver outside the transaction).

Explain without notes:
- [ ] What breaks if you send the webhook directly from the request handler?
- [ ] Why is delivery at-least-once, and what must receivers do about it?
- [ ] What does `FOR UPDATE SKIP LOCKED` buy you?
- [ ] Why does the signature include a timestamp?

## Week 4 (by Jan 3): settlement + reconciliation

1. `run_settlement` and `run_reconciliation` in `app/jobs.py`. [P§4f]
2. `make break` followed by reconcile.
3. Exercise: implement **partial refunds** (from the README roadmap). It touches the schema, state machine, ledger, processor, recon and tests: a full end-to-end change you made yourself.

Explain without notes:
- [ ] Why is a settlement entry posted even when the payment was already refunded?
- [ ] Name each break type and a real-world cause of each.
- [ ] Why does recon also check our own ledger against our own state machine?

## Week 5 (by Jan 10): chaos test, polish, ship

1. `scripts/chaos_test.py`. Run it at 2,000, then 10,000 payments. Save the output.
2. Record a 2-minute demo: a duplicate request, a timeout, a crash, chaos results, a reconciliation break.
3. Put the README numbers (payments, concurrency, failure rates, time) into your resume bullet. Use only numbers you actually measured.

## Interview stories this project gives you

- **"Tell me about a hard bug."** The crash between the processor call and recording the result. Why naive retries double-charge, and how idempotent processor calls plus key takeover fix it.
- **"Design a payment system."** Draw the architecture diagram from the README and walk through the three phases.
- **"How do you know it's correct?"** Invariants in the database, the chaos test, reconciliation.
- **"What would you change at scale?"** Lease-based outbox, partitioned ledger tables, cached balances with snapshots, a separate ledger service, per-merchant locks vs hot accounts.
