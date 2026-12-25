#!/usr/bin/env python3
"""Generate a payout CSV with realistic problems in it. Standard library only.

    python3 scripts/generate_csv.py --rows 500000 --out payouts-500k.csv

The mix, by default: 94% new payouts, 2% repeats with a newer timestamp, 2% repeats with a
stale timestamp and 2% malformed rows. The same seed always produces the same file.
"""

import argparse
import random
from datetime import UTC, datetime, timedelta

BASE_TIME = datetime(2026, 12, 1, tzinfo=UTC)
FIRST_RECIPIENT, RECIPIENTS = 1_001, 2_000  # matches the seeded accounts


def malformed(rng: random.Random, n: int, stamp: str) -> str:
    recipient = FIRST_RECIPIENT + rng.randrange(RECIPIENTS)
    return rng.choice(
        (
            f"bad-{n},{recipient},-500,{stamp}",
            f"bad-{n},{recipient},12.50,{stamp}",
            f"bad-{n},{recipient},,{stamp}",
            f"bad-{n},not-an-account,1000,{stamp}",
            f"bad-{n},999999999,1000,{stamp}",
            f"bad-{n},{recipient},1000,yesterday",
            f",{recipient},1000,{stamp}",
            f"bad-{n},{recipient}",
            f'"bad-{n},{recipient},1000,{stamp}',
            f"bad-{n},{recipient},1000,{stamp},extra",
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--out", default="payouts-500k.csv")
    parser.add_argument("--prefix", default="pay", help="external_ref prefix; change it for new payouts")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--duplicates", type=float, default=0.02)
    parser.add_argument("--stale", type=float, default=0.02)
    parser.add_argument("--malformed", type=float, default=0.02)
    parser.add_argument("--max-amount-cents", type=int, default=20_000)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    counts = {"new": 0, "newer duplicate": 0, "stale duplicate": 0, "malformed": 0}
    latest: list[int] = []  # latest[i] is the newest timestamp written for ref i, in seconds

    with open(args.out, "w", encoding="utf-8", newline="") as file:
        file.write("external_ref,recipient_account_id,amount_cents,updated_at\n")
        for n in range(args.rows):
            roll = rng.random()
            amount = rng.randint(100, args.max_amount_cents)
            recipient = FIRST_RECIPIENT + int(RECIPIENTS * rng.random() ** 2)  # some are popular
            if roll < args.malformed:
                file.write(malformed(rng, n, BASE_TIME.isoformat()) + "\n")
                counts["malformed"] += 1
                continue
            if latest and roll < args.malformed + args.duplicates:
                ref = rng.randrange(len(latest))
                latest[ref] += rng.randint(1, 3_600)
                offset = latest[ref]
                counts["newer duplicate"] += 1
            elif latest and roll < args.malformed + args.duplicates + args.stale:
                ref = rng.randrange(len(latest))
                offset = latest[ref] - rng.randint(1, 3_600)
                counts["stale duplicate"] += 1
            else:
                ref = len(latest)
                offset = rng.randrange(86_400)
                latest.append(offset)
                counts["new"] += 1
            stamp = (BASE_TIME + timedelta(seconds=offset)).isoformat()
            file.write(f"{args.prefix}-{ref:07d},{recipient},{amount},{stamp}\n")

    print(f"wrote {args.rows} rows to {args.out}")
    for kind, count in counts.items():
        print(f"  {kind}: {count}")


if __name__ == "__main__":
    main()
