"""Background worker: delivers webhooks from the outbox and resolves stuck payments.

Run with: python -m workers.run_worker
You can run several copies; FOR UPDATE SKIP LOCKED keeps them from colliding.
"""

import logging
import signal
import time

from app.config import load_settings
from app.db import make_pool
from app.jobs import resolve_stuck
from app.processor import FakeProcessor
from app.webhooks import deliver_pending

log = logging.getLogger("worker")
RESOLVE_EVERY_S = 15


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings()
    pool = make_pool(settings.database_url, max_size=4)
    processor = FakeProcessor(pool, settings.processor_failures)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    if not settings.webhook_url:
        log.warning("WEBHOOK_URL not set: events will stay in the outbox undelivered")

    last_resolve = 0.0
    while running:
        try:
            busy = False
            if settings.webhook_url:
                stats = deliver_pending(pool, settings.webhook_url, settings.webhook_secret,
                                        settings.webhook_max_attempts)
                busy = any(stats.values())
                if busy:
                    log.info("webhooks %s", stats)
            if time.monotonic() - last_resolve > RESOLVE_EVERY_S:
                stats = resolve_stuck(pool, processor, settings.stuck_after_s)
                if stats["checked"]:
                    log.info("resolver %s", stats)
                last_resolve = time.monotonic()
            if not busy:
                time.sleep(0.5)
        except Exception:
            log.exception("worker loop error; continuing")
            time.sleep(2)
    pool.close()


if __name__ == "__main__":
    main()
