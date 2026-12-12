"""Settings, read from environment variables.

Settings is deliberately a plain (mutable) dataclass so tests can flip
failure-injection knobs on a running app.
"""

import os
from dataclasses import dataclass, field


@dataclass
class FailureConfig:
    """Chaos knobs for the fake processor. All rates are probabilities 0..1."""

    decline_rate: float = 0.0          # random card declines
    timeout_before_rate: float = 0.0   # request lost on the way in: processor did nothing
    timeout_after_rate: float = 0.0    # response lost on the way back: processor DID the work
    latency_ms: int = 0                # max random latency per call


@dataclass
class Settings:
    database_url: str = "postgresql://ledgerline:ledgerline@localhost:5432/ledgerline"
    # How long a request "owns" an idempotency key before another request may take over.
    idempotency_lock_timeout_s: float = 30.0
    # Probability of a simulated crash right after the processor call (chaos testing only).
    crash_rate: float = 0.0
    # Payments stuck in created/unknown longer than this are resolved by the worker.
    stuck_after_s: float = 60.0
    webhook_url: str | None = None
    webhook_secret: str = "whsec_dev_only_change_me"
    webhook_max_attempts: int = 8
    processor_failures: FailureConfig = field(default_factory=FailureConfig)


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def load_settings() -> Settings:
    return Settings(
        database_url=os.getenv("DATABASE_URL", Settings.database_url),
        idempotency_lock_timeout_s=_float("IDEMPOTENCY_LOCK_TIMEOUT_S", 30.0),
        crash_rate=_float("CRASH_RATE", 0.0),
        stuck_after_s=_float("STUCK_AFTER_S", 60.0),
        webhook_url=os.getenv("WEBHOOK_URL") or None,
        webhook_secret=os.getenv("WEBHOOK_SECRET", Settings.webhook_secret),
        webhook_max_attempts=int(os.getenv("WEBHOOK_MAX_ATTEMPTS", "8")),
        processor_failures=FailureConfig(
            decline_rate=_float("PROCESSOR_DECLINE_RATE", 0.0),
            timeout_before_rate=_float("PROCESSOR_TIMEOUT_BEFORE_RATE", 0.0),
            timeout_after_rate=_float("PROCESSOR_TIMEOUT_AFTER_RATE", 0.0),
            latency_ms=int(os.getenv("PROCESSOR_LATENCY_MS", "0")),
        ),
    )
