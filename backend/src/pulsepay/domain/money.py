"""Money is always an integer number of cents. No floats, anywhere."""

FEE_BASIS_POINTS = 100  # 1%
MAX_AMOUNT_CENTS = 1_000_000_000_000  # $10bn; keeps sums far inside BIGINT


def platform_fee(amount_cents: int) -> int:
    """1% of the payout, rounded half up to the nearest cent."""
    return (amount_cents * FEE_BASIS_POINTS + 5_000) // 10_000
