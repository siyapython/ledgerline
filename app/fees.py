"""Platform fee: 2.9% + 30 cents, all in integer cents (never floats)."""

PERCENT_BPS = 290    # basis points: 290 bps = 2.90%
FIXED_CENTS = 30


def compute_fee(amount_cents: int) -> int:
    # (amount * 290 + 5000) // 10000 rounds half-up without touching floats.
    return (amount_cents * PERCENT_BPS + 5_000) // 10_000 + FIXED_CENTS
