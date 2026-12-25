#!/usr/bin/env python3
"""End-to-end verification against the running stack, crashes included.

    docker compose up --build -d
    python3 scripts/verify.py

Every check goes through the public API; the last one audits the database. Needs only Python 3
and the docker CLI. Exits non-zero if anything fails. Takes about a minute.
"""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
API = os.environ.get("PULSEPAY_API", "http://localhost:8000")
RUN = uuid.uuid4().hex[:8]
STAMP = "2026-12-01T10:00:00Z"
CRASH_ROWS = 60_000
results: list[bool] = []


def call(method: str, path: str, body=None, headers=None) -> tuple[int, bytes]:
    data = json.dumps(body).encode() if isinstance(body, dict) else body
    kind = "application/json" if isinstance(body, dict) else "text/csv"
    request = urllib.request.Request(
        API + path, data=data, method=method, headers={"Content-Type": kind, **(headers or {})}
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def get(path: str):
    status, body = call("GET", path)
    if status != 200:
        raise RuntimeError(f"GET {path} returned {status}: {body[:200]!r}")
    return json.loads(body)


def compose(*args: str) -> str:
    done = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, check=False
    )
    if done.returncode:
        raise RuntimeError(done.stderr.strip())
    return done.stdout


def sql(query: str) -> str:
    return compose("exec", "-T", "postgres", "psql", "-U", "pulsepay", "-Atc", query).strip()


def wait_for(what: str, condition: Callable, timeout_s: float = 60, every_s: float = 0.2):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if value := condition():
            return value
        time.sleep(every_s)
    raise RuntimeError(f"timed out waiting for {what}")


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{f'  ({detail})' if detail else ''}", flush=True)


def concurrently(count: int, job: Callable[[int], object]) -> list:
    with ThreadPoolExecutor(count) as pool:
        return list(pool.map(job, range(count)))


def transfer(source: int, target: int, amount: int, key: str) -> tuple[int, bytes]:
    body = {"from_account_id": source, "to_account_id": target, "amount_cents": amount}
    return call("POST", "/transfers", body, {"Idempotency-Key": f"{RUN}-{key}"})


def balance(account: int) -> int:
    return get(f"/accounts/{account}")["balance_cents"]


def transfers() -> None:
    before = balance(1001), balance(1002)
    answers = concurrently(
        100, lambda n: transfer(*((1001, 1002) if n % 2 else (1002, 1001)), 5, f"opposing-{n}")
    )
    codes = Counter(status for status, _ in answers)
    unchanged = (balance(1001), balance(1002)) == before
    check("100 opposing transfers all succeed and cancel out", codes == {201: 100} and unchanged)

    answers = concurrently(20, lambda _: transfer(1003, 1004, 10, "retry"))
    check("20 concurrent retries of one key move money once", len(set(answers)) == 1)
    check("same key with another payload is refused", transfer(1003, 1004, 11, "retry")[0] == 409)

    available = balance(1005)
    share = available // 3
    answers = concurrently(12, lambda n: transfer(1005, 1006, share, f"spend-{n}"))
    paid = sum(status == 201 for status, _ in answers)
    left = balance(1005)
    check("concurrent spending cannot overdraw", left == available - paid * share >= 0, f"{paid} paid")
    transfer(1006, 1005, paid * share, "refund")


def upload(tenant: int, rows: list[str]) -> str:
    content = "external_ref,recipient_account_id,amount_cents,updated_at\n" + "\n".join(rows)
    status, body = call("POST", f"/tenants/{tenant}/payout-batches", content.encode())
    if status != 202:
        raise RuntimeError(f"upload returned {status}: {body!r}")
    return json.loads(body)["id"]


def crash_recovery() -> None:
    """SIGKILL the batch worker once while reading rows and once while paying them."""
    wallet = balance(101)
    rows = [f"crash-{RUN}-{n},{1001 + n % 2000},{100 + n % 900},{STAMP}" for n in range(CRASH_ROWS)]
    batch_id = upload(1, rows)
    batch = lambda: get(f"/tenants/1/payout-batches/{batch_id}")  # noqa: E731
    killed_at = []
    for phase, progress in (("INGESTING", "rows_processed"), ("SETTLING", "payouts_settled")):
        wait_for(
            phase,
            lambda phase=phase, progress=progress: (b := batch())["status"] == phase and b[progress],
            every_s=0.05,
        )
        compose("kill", "-s", "SIGKILL", "batch-worker")
        killed_at.append(f"{phase.lower()} at {batch()[progress]}")
        compose("up", "-d", "--no-deps", "--no-build", "batch-worker")
    done = wait_for("batch", lambda: (b := batch())["status"] == "COMPLETED" and b)
    expected = sum(100 + n % 900 for n in range(CRASH_ROWS))
    ok = done["rows_processed"] == done["payouts_settled"] == CRASH_ROWS
    check("batch survives two worker SIGKILLs", ok, ", ".join(killed_at))
    check("wallet is debited exactly once", wallet - balance(101) == expected)
    events = sql(
        "SELECT count(*), count(DISTINCT (e.payout_id, e.payout_version)) FROM webhook_events e "
        f"JOIN payouts p ON p.id = e.payout_id WHERE p.batch_id = '{batch_id}'"
    )
    check("exactly two webhook events per payout", events == f"{2 * CRASH_ROWS}|{2 * CRASH_ROWS}")

    again = upload(1, rows[:5_000])
    done = wait_for(
        "re-upload",
        lambda: (b := get(f"/tenants/1/payout-batches/{again}"))["status"] == "COMPLETED" and b,
    )
    check("re-uploading the file pays nothing", (done["rows_unchanged"], done["payouts_settled"]) == (5_000, 0))


def paging_during_ingestion() -> None:
    newest = get("/tenants/1/payouts?limit=1")["items"][0]["id"]
    batch_id = upload(1, [f"page-{RUN}-{n},1001,100,{STAMP}" for n in range(20_000)])
    seen, cursor = [], ""
    for _ in range(40):
        page = get(f"/tenants/1/payouts?limit=500{cursor}")
        seen += [item["id"] for item in page["items"]]
        if page["next_cursor"] is None:
            break
        cursor = f"&cursor={page['next_cursor']}"
    old = [i for i in seen if i <= newest]
    expected = int(
        sql(f"SELECT count(*) FROM payouts WHERE tenant_id = 1 AND id BETWEEN {seen[-1]} AND {newest}")
    )
    ordered = all(a > b for a, b in zip(seen, seen[1:]))
    check("paging during ingestion has no gaps or repeats", ordered and len(old) == expected, f"{len(seen)} rows")
    wait_for("batch", lambda: get(f"/tenants/1/payout-batches/{batch_id}")["status"] == "COMPLETED")


def analytics() -> None:
    def loads() -> float:
        text = call("GET", "/metrics")[1].decode()
        found = [x for x in text.splitlines() if x.startswith('pulsepay_cache_lookups_total{result="load"}')]
        return float(found[0].split()[-1]) if found else 0

    time.sleep(2.1)  # let the cached entry expire
    before, started = loads(), time.monotonic()
    answers = concurrently(100, lambda _: call("GET", "/tenants/1/analytics")[0])
    elapsed, used = time.monotonic() - started, loads() - before
    # A burst that straddles an expiry legitimately loads twice; the dashboard may add one more.
    check("100 analytics refreshes barely touch the database", set(answers) == {200} and used <= 3,
          f"{used:.0f} database loads, {elapsed * 1000:.0f} ms in total")


def webhooks() -> None:
    """Tenant 3 answers after 10 s, tenant 2 is healthy. The dispatcher dies half way through."""
    body = {"slow_tenant_id": 3, "healthy_tenant_id": 2, "events_per_tenant": 200}
    try:
        burst = json.loads(call("POST", "/simulations/webhook-burst", body)[1])["burst_id"]
        progress = lambda: {r["tenant_id"]: r for r in get(f"/simulations/webhook-burst/{burst}")}  # noqa: E731
        done = wait_for("healthy tenant", lambda: (p := progress())[2]["delivered"] == 200 and p, 20)
        check("a slow tenant does not delay a healthy one", done[2]["delivered_p95_ms"] < 5_000,
              f"healthy p95 {done[2]['delivered_p95_ms']} ms, slow delivered {done[3]['delivered']}")
        compose("kill", "-s", "SIGKILL", "webhook-worker")
        call("PUT", "/mock-webhook/3/mode", {"mode": "200"})
        compose("up", "-d", "--no-deps", "--no-build", "webhook-worker")
        done = wait_for("slow tenant", lambda: (p := progress())[3]["delivered"] == 200 and p, 45)
        check("after a dispatcher SIGKILL every event still arrives", done[3]["dead"] == 0)
    finally:
        call("PUT", "/mock-webhook/3/mode", {"mode": "200"})


def audit() -> None:
    system = get("/system/balance")
    check("total system balance equals money funded", system["drift_cents"] == 0, f"{system['total_cents']} cents")
    for name, query in {
        "no balance is negative": "SELECT count(*) FROM accounts WHERE balance_cents < 0",
        "every balance equals its ledger": """SELECT count(*) FROM accounts a LEFT JOIN
            (SELECT account_id, sum(amount_cents) AS total FROM ledger_entries GROUP BY 1) l
            ON l.account_id = a.id WHERE a.balance_cents <> COALESCE(l.total, 0)""",
        "every journal sums to zero": """SELECT count(*) FROM (SELECT 1 FROM ledger_entries
            WHERE kind <> 'FUNDING' GROUP BY journal_id HAVING sum(amount_cents) <> 0) x""",
        "escrow equals the fees of settled payouts": """SELECT count(*) FROM accounts WHERE
            kind = 'PLATFORM_FEE_ESCROW' AND balance_cents <>
            (SELECT COALESCE(sum(fee_cents), 0) FROM payouts WHERE status = 'SETTLED')""",
    }.items():
        check(name, sql(query) == "0")


def main() -> None:
    started = time.monotonic()
    for step in (transfers, webhooks, crash_recovery, paging_during_ingestion, analytics, audit):
        try:
            step()
        except Exception as error:  # report the step and carry on with the others
            check(step.__name__, False, str(error))
    failed = results.count(False)
    print(f"\n{len(results) - failed} passed, {failed} failed in {time.monotonic() - started:.0f}s")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
