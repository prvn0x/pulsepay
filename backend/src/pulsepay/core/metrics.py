from prometheus_client import Counter, Histogram

HTTP_REQUESTS = Counter(
    "pulsepay_http_requests_total", "HTTP requests", ["method", "route", "status"]
)
HTTP_LATENCY = Histogram("pulsepay_http_request_seconds", "HTTP latency", ["method", "route"])

TRANSFERS = Counter("pulsepay_transfers_total", "Wallet transfers", ["outcome"])
BATCH_ROWS = Counter("pulsepay_batch_rows_total", "CSV rows processed", ["outcome"])
PAYOUTS = Counter("pulsepay_payouts_total", "Payouts reaching a terminal state", ["status"])
CHUNK_LATENCY = Histogram("pulsepay_chunk_seconds", "Worker chunk duration", ["phase"])
CHUNK_FAILURES = Counter("pulsepay_chunk_failures_total", "Worker chunks rolled back")

WEBHOOK_ATTEMPTS = Counter("pulsepay_webhook_attempts_total", "Webhook sends", ["outcome"])
WEBHOOK_LATENCY = Histogram("pulsepay_webhook_seconds", "Webhook response time")

CACHE_LOOKUPS = Counter("pulsepay_cache_lookups_total", "Read-cache results", ["result"])
