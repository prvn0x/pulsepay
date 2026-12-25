"""Webhook signatures: HMAC-SHA256 over `<unix time>.<body>`.

Signing the time as well lets receivers reject captured requests replayed later.
"""

import hashlib
import hmac
import time

SIGNATURE_HEADER = "X-PulsePay-Signature"
EVENT_ID_HEADER = "X-PulsePay-Event-Id"
TOLERANCE_S = 300


def sign(secret: str, body: bytes, timestamp: int | None = None) -> str:
    moment = int(time.time()) if timestamp is None else timestamp
    return f"t={moment},v1={_digest(secret, body, moment)}"


def verify(secret: str, body: bytes, header: str, now: float | None = None) -> bool:
    try:
        parts = dict(part.split("=", 1) for part in header.split(","))
        moment, given = int(parts["t"]), parts["v1"]
    except (ValueError, KeyError):
        return False
    if abs((time.time() if now is None else now) - moment) > TOLERANCE_S:
        return False
    return hmac.compare_digest(_digest(secret, body, moment).encode(), given.encode())


def _digest(secret: str, body: bytes, moment: int) -> str:
    return hmac.new(secret.encode(), f"{moment}.".encode() + body, hashlib.sha256).hexdigest()
