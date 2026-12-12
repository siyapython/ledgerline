"""A tiny webhook receiver, playing the role of a merchant's server.

It verifies signatures, dedupes events by id (because delivery is at-least-once),
and can be made flaky with --fail-rate to watch retries and backoff happen.

    python scripts/webhook_receiver.py --port 9000 --fail-rate 0.2
"""

import argparse
import json
import os
import random
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.webhooks import EVENT_ID_HEADER, SIGNATURE_HEADER, verify  # noqa: E402

SEEN: set[str] = set()
SEEN_LOCK = threading.Lock()


def make_handler(secret: str, fail_rate: float):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if not verify(secret, self.headers.get(SIGNATURE_HEADER, ""), body):
                return self._reply(400, "bad signature")
            if random.random() < fail_rate:
                return self._reply(500, "simulated receiver outage")
            event = json.loads(body)
            event_id = self.headers.get(EVENT_ID_HEADER) or event["id"]
            with SEEN_LOCK:
                duplicate = event_id in SEEN
                SEEN.add(event_id)
            if duplicate:
                print(f"dup   {event['type']:<20} {event_id} (ignored)", flush=True)
            else:
                d = event["data"]
                print(f"event {event['type']:<20} payment={d['id']} amount={d['amount_cents']}", flush=True)
            self._reply(200, "ok")

        def _reply(self, code: int, msg: str):
            self.send_response(code)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(msg.encode())

        def log_message(self, *args):  # silence default access log
            pass

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--fail-rate", type=float, default=float(os.getenv("RECEIVER_FAIL_RATE", "0")))
    ap.add_argument("--secret", default=os.getenv("WEBHOOK_SECRET", "whsec_dev_only_change_me"))
    args = ap.parse_args()
    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(args.secret, args.fail_rate))
    print(f"webhook receiver on :{args.port} (fail rate {args.fail_rate})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
