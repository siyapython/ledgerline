"""Chaos test: hammer the API with concurrent, duplicated, retried requests while
the processor drops responses and the server 'crashes', then prove the books
still balance.

Start the stack in chaos mode first (see README), then:

    python scripts/chaos_test.py --payments 2000 --concurrency 50
    python scripts/chaos_test.py --payments 10000 --concurrency 100   # the resume number

Standard library only, so it runs anywhere.

What it asserts at the end:
  1. Every idempotency key maps to exactly ONE payment, no matter how many
     duplicate or retried requests were sent with it.
  2. This run created exactly as many payments as it intended (no duplicates).
  3. The ledger sums to zero and every journal entry balances.
  4. Reconciliation against the processor finds zero breaks.
"""

import argparse
import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

RETRYABLE = {409, 500, 502, 503, None}


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")
        self.stats = Counter()
        self._lock = threading.Lock()

    def _count(self, name: str) -> None:
        with self._lock:
            self.stats[name] += 1

    def call(self, method: str, path: str, body: dict | None = None, key: str | None = None,
             timeout: float = 15.0) -> tuple[int | None, dict | None]:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if key:
            req.add_header("Idempotency-Key", key)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status, raw = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            status, raw = e.code, e.read()
        except (urllib.error.URLError, OSError, TimeoutError):
            self._count("network_error")
            return None, None
        self._count(f"http_{status}")
        try:
            return status, json.loads(raw) if raw else None
        except json.JSONDecodeError:
            return status, None

    def with_retries(self, method: str, path: str, body: dict | None, key: str,
                     max_attempts: int = 40) -> tuple[int | None, dict | None]:
        """What a well-behaved client does: retry with the SAME key until a final answer."""
        delay = 0.05
        for _ in range(max_attempts):
            status, data = self.call(method, path, body, key)
            if status not in RETRYABLE:
                return status, data
            self._count("client_retry")
            time.sleep(delay * (0.5 + random.random()))
            delay = min(delay * 2, 2.0)
        self._count("gave_up")
        return None, None


def payment_id_of(data: dict | None) -> str | None:
    if not data:
        return None
    return data.get("id") or data.get("error", {}).get("payment_id")


def send_maybe_duplicated(client: Client, method: str, path: str, body: dict | None, key: str,
                          dup_rate: float) -> list[tuple[int | None, dict | None]]:
    """Sometimes fire the same request twice AT THE SAME TIME (double-click, proxy retry)."""
    copies = 2 if random.random() < dup_rate else 1
    results: list = [None] * copies

    def go(i):
        results[i] = client.with_retries(method, path, body, key)

    threads = [threading.Thread(target=go, args=(i,)) for i in range(copies)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--payments", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=50)
    ap.add_argument("--dup-rate", type=float, default=0.3, help="chance a request is sent twice concurrently")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()
    if args.seed is not None:
        random.seed(args.seed)

    client = Client(args.api)
    status, _ = client.call("GET", "/health")
    if status != 200:
        print(f"API not reachable at {args.api}. Start it first (see README).")
        return 2

    _, inv0 = client.call("GET", "/admin/invariants")
    baseline = inv0["payments_total"] if inv0 else 0
    run = uuid.uuid4().hex[:8]
    started = time.time()
    print(f"run {run}: {args.payments} payments, concurrency {args.concurrency}, dup rate {args.dup_rate}")

    # --- Phase 1: create payments --------------------------------------------------
    key_to_ids: dict[str, set] = {}
    final: dict[str, dict] = {}
    lock = threading.Lock()

    def create(i: int):
        key = f"chaos-{run}-{i}"
        amount = random.randint(5, 50_000) * 100 + random.choice([0, 0, 0, 0, 0, 0, 0, 0, 0, 2])
        body = {"amount_cents": max(amount, 50), "merchant_id": f"m_{random.randint(1, 20)}",
                "capture": random.random() < 0.7}
        results = send_maybe_duplicated(client, "POST", "/payments", body, key, args.dup_rate)
        ids = {payment_id_of(d) for _, d in results if payment_id_of(d)}
        with lock:
            key_to_ids[key] = ids
            for s, d in results:
                if s in (200, 201, 402) and d:
                    final[key] = d

    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(create, range(args.payments)))
    print(f"  created in {time.time() - started:.1f}s")

    # --- Phase 2: capture / cancel / refund some of them ------------------------------
    by_status: dict[str, list[str]] = {}
    for d in final.values():
        by_status.setdefault(d["status"], []).append(d["id"])

    def follow_up(item: tuple[str, str]):
        action, pid = item
        send_maybe_duplicated(client, "POST", f"/payments/{pid}/{action}", None,
                              f"chaos-{run}-{action}-{pid}", args.dup_rate)

    work = []
    for pid in by_status.get("authorized", []):
        work.append(("capture" if random.random() < 0.6 else "cancel", pid))
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(follow_up, work))

    refunds = [("refund", pid) for pid in by_status.get("captured", []) if random.random() < 0.2]
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(follow_up, refunds))

    # --- Phase 3: back-office jobs ---------------------------------------------------
    print("  resolving stuck payments, settling, refunding after settlement, reconciling...")
    _, resolved = client.call("POST", "/admin/resolve-stuck?older_than_s=0", timeout=120)
    _, settled = client.call("POST", "/admin/settle", timeout=300)

    # A few refunds AFTER settlement: money already reached our bank.
    with lock:
        captured_ids = [d["id"] for d in final.values() if d["status"] == "captured"]
    late = [("refund", pid) for pid in random.sample(captured_ids, k=min(25, len(captured_ids)))]
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(follow_up, late))
    client.call("POST", "/admin/resolve-stuck?older_than_s=0", timeout=120)

    _, recon = client.call("POST", "/admin/reconcile", timeout=300)
    _, inv = client.call("GET", "/admin/invariants", timeout=120)

    # --- Verdict ---------------------------------------------------------------------
    multi = {k: v for k, v in key_to_ids.items() if len(v) > 1}
    missing = [k for k, v in key_to_ids.items() if len(v) == 0]
    checks = {
        "each key -> exactly one payment": not multi and not missing,
        "payments created == logical payments": bool(inv and inv["payments_total"] - baseline == args.payments),
        "ledger sums to zero": bool(inv and inv["checks"]["ledger_sums_to_zero"]),
        "every journal entry balances": bool(inv and inv["checks"]["no_unbalanced_entries"]),
        "reconciliation: zero breaks": bool(recon and recon["breaks"] == 0),
    }

    print("\n=== client-side traffic ===")
    for k, v in sorted(client.stats.items()):
        print(f"  {k:<16} {v}")
    print("\n=== server state ===")
    print(f"  payments by status: {inv['payments_by_status'] if inv else '?'}")
    print(f"  processor charges:  {inv['processor_charges'] if inv else '?'}")
    print(f"  ledger total:       {inv['ledger_total_cents'] if inv else '?'} cents")
    print(f"  platform balances:  {inv['platform_balances_cents'] if inv else '?'}")
    print(f"  resolver:           {resolved}")
    print(f"  settlement:         {settled}")
    print(f"  recon breaks:       {recon['breaks_by_kind'] if recon else '?'}")
    if multi:
        print(f"  KEYS WITH >1 PAYMENT: {list(multi.items())[:5]}")
    if missing:
        print(f"  keys with no final answer: {len(missing)} (client gave up)")

    print("\n=== verdict ===")
    for name, ok in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print(f"\nTotal time {time.time() - started:.1f}s")
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
