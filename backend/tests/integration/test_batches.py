import asyncio
import os

import asyncpg
import pytest

from pulsepay.services import batches, ingestion, settlement
from pulsepay.workers.batch_worker import BatchWorker
from tests.integration.conftest import upload_files

T1, T2, T3 = (f"2026-12-01T{hour}:00:00Z" for hour in (10, 11, 12))


async def payouts(client, tenant: int = 1) -> dict[str, dict]:
    page = (await client.get(f"/tenants/{tenant}/payouts?limit=500")).json()
    return {p["external_ref"]: p for p in page["items"]}


async def test_batch_settles_and_takes_the_fee(client, process, assert_books_balance, settings):
    batch = await process(f"a,1001,10000,{T1}", f"b,1002,5000,{T1}")
    assert batch["status"] == "COMPLETED"
    assert (batch["rows_accepted"], batch["payouts_settled"]) == (2, 2)
    assert (await payouts(client))["a"]["fee_cents"] == 100
    assert (await client.get("/accounts/1001")).json()["balance_cents"] == 100_000 + 9_900
    assert (await client.get("/accounts/101")).json()["balance_cents"] == 50_000_000_000 - 15_000
    assert (await client.get("/system/balance")).json()["drift_cents"] == 0
    assert upload_files(settings) == []
    await assert_books_balance()


async def test_invalid_rows_are_reported_and_do_not_fail_the_batch(client, process):
    batch = await process(
        f"ok,1001,100,{T1}",
        f"=cmd,1001,-5,{T1}",
        f"x,424242,100,{T1}",
        f"own-wallet,101,100,{T1}",
        f"escrow,1,100,{T1}",
        f'"broken,1001,100,{T1}',
    )
    assert (batch["rows_processed"], batch["rows_accepted"], batch["rows_invalid"]) == (6, 1, 5)
    report = await client.get(f"/tenants/1/payout-batches/{batch['id']}/errors.csv")
    lines = report.text.strip().split("\r\n")
    assert [line.split(",")[:2] for line in lines[1:]] == [
        ["3", "INVALID_AMOUNT"],
        ["4", "UNKNOWN_RECIPIENT"],
        ["5", "UNKNOWN_RECIPIENT"],
        ["6", "UNKNOWN_RECIPIENT"],
        ["7", "MALFORMED_ROW"],
    ]
    assert "\"'=cmd" in lines[1]
    assert (
        await client.get(f"/tenants/2/payout-batches/{batch['id']}/errors.csv")
    ).status_code == 404


async def test_newest_row_in_a_file_is_paid_wherever_it_is(client, process, assert_books_balance):
    filler = [f"f{n},1005,100,{T1}" for n in range(120)]  # pushes repeats into other chunks
    batch = await process(
        f"a,1001,100,{T1}",
        *filler,
        f"a,1002,900,{T3}",
        *(f"g{n},1005,1,{T1}" for n in range(80)),
        f"a,1003,500,{T2}",
    )
    paid = (await payouts(client))["a"]
    assert (paid["amount_cents"], paid["recipient_account_id"]) == (900, 1002)
    assert batch["rows_stale"] == 1
    assert batch["payouts_settled"] == 201
    await assert_books_balance()


async def test_reupload_changes_nothing(client, process, assert_books_balance):
    rows = [f"r{n},1001,100,{T1}" for n in range(130)]
    await process(*rows)
    wallet = (await client.get("/accounts/101")).json()["balance_cents"]
    again = await process(*rows)
    assert (again["rows_unchanged"], again["rows_accepted"], again["payouts_settled"]) == (
        130,
        0,
        0,
    )
    assert (await client.get("/accounts/101")).json()["balance_cents"] == wallet
    await assert_books_balance()


async def test_older_or_newer_rows_cannot_change_a_settled_payout(client, process):
    await process(f"a,1001,100,{T2}")
    batch = await process(f"a,1002,999,{T1}", f"b,1001,1,{T1}")
    assert (batch["rows_stale"], batch["rows_accepted"]) == (1, 1)
    batch = await process(f"a,1002,999,{T3}")
    assert batch["rows_invalid"] == 1
    report = await client.get(f"/tenants/1/payout-batches/{batch['id']}/errors.csv")
    assert "ALREADY_SETTLED" in report.text
    assert (await payouts(client))["a"]["amount_cents"] == 100


async def test_uncovered_payouts_fail_and_a_newer_row_retries_them(
    client, process, assert_books_balance
):
    batch = await process(f"big,1001,5000001,{T1}", f"small,1001,100,{T1}", tenant=3)
    assert (batch["payouts_failed"], batch["payouts_settled"]) == (1, 1)
    assert (await payouts(client, 3))["big"]["failure_reason"] == "INSUFFICIENT_FUNDS"

    stale = await process(f"big,1001,50,{T1}", tenant=3)
    assert (stale["rows_stale"], stale["payouts_settled"]) == (1, 0)
    await process(f"big,1001,2000,{T2}", tenant=3)
    retried = (await payouts(client, 3))["big"]
    assert (retried["status"], retried["amount_cents"], retried["version"]) == ("SETTLED", 2000, 4)
    analytics = (await client.get("/tenants/3/analytics")).json()
    assert (analytics["settled_count"], analytics["failed_count"]) == (2, 1)
    await assert_books_balance()


@pytest.mark.parametrize("crash_at", range(1, 14))
async def test_crash_at_any_chunk_recovers_without_double_paying(
    ctx, client, upload, monkeypatch, assert_books_balance, crash_at
):
    """Kill the worker at the end of chunk N, after all its writes but before the commit."""
    rows = [f"r{n},{1001 + n % 7},{100 + n},{T1}" for n in range(120)]
    batch_id = (await upload(*rows)).json()["id"]
    chunks = 0

    class Killed(BaseException):
        pass

    def crashing(original):
        async def run(*args):
            nonlocal chunks
            result = await original(*args)
            chunks += 1
            if chunks == crash_at:
                raise Killed
            return result

        return run

    monkeypatch.setattr(
        "pulsepay.workers.batch_worker.ingest_chunk", crashing(ingestion.ingest_chunk)
    )
    monkeypatch.setattr(
        "pulsepay.workers.batch_worker.settle_chunk", crashing(settlement.settle_chunk)
    )
    crashed = False
    while True:
        try:
            if not await BatchWorker(ctx.db, ctx.settings).run_once():
                break
        except Killed:
            crashed = True
    assert crashed == (crash_at <= 10)  # 3 ingest chunks, 6 settle chunks, 1 to finish
    batch = (await client.get(f"/tenants/1/payout-batches/{batch_id}")).json()
    assert (batch["status"], batch["rows_processed"], batch["payouts_settled"]) == (
        "COMPLETED",
        120,
        120,
    )
    wallet = (await client.get("/accounts/101")).json()["balance_cents"]
    assert wallet == 50_000_000_000 - sum(100 + n for n in range(120))
    async with ctx.db.connection() as conn:
        assert await conn.fetchval("SELECT count(*) FROM webhook_events") == 240
    await assert_books_balance()


async def test_parallel_workers_share_the_queue_safely(ctx, client, upload, assert_books_balance):
    for tenant in (1, 2, 3):
        for part in range(2):
            await upload(
                *(f"p{part}-{n},{1001 + n % 5},100,{T1}" for n in range(150)), tenant=tenant
            )

    async def drain() -> None:
        idle = 0
        while idle < 5:
            busy = await BatchWorker(ctx.db, ctx.settings).run_once()
            idle = 0 if busy else idle + 1
            await asyncio.sleep(0 if busy else 0.02)

    await asyncio.gather(*(drain() for _ in range(4)))
    async with ctx.db.connection() as conn:
        done = await conn.fetch("SELECT status, payouts_settled FROM payout_batches")
    assert [tuple(row) for row in done] == [("COMPLETED", 150)] * 6
    await assert_books_balance()


async def test_small_batch_is_not_stuck_behind_a_big_one(client, upload, worker):
    await upload(*(f"r{n},1001,100,{T1}" for n in range(1_000)), tenant=1)
    small = (await upload(f"a,1001,100,{T1}", tenant=2)).json()["id"]
    for _ in range(8):
        await worker.run_once()
    assert (await client.get(f"/tenants/2/payout-batches/{small}")).json()["status"] == "COMPLETED"


async def test_unprocessable_batch_is_given_up_and_unblocks_the_next(ctx, client, upload, settings):
    broken = (await upload(f"a,1001,100,{T1}")).json()["id"]
    batches.batch_path(settings.upload_dir, broken).unlink()
    healthy = (await upload(f"b,1001,100,{T1}")).json()["id"]
    worker = BatchWorker(ctx.db, ctx.settings)
    for _ in range(12):
        await worker.run_once()
        async with ctx.db.connection() as conn:
            await conn.execute("UPDATE payout_batches SET next_run_at = now()")
    failed = (await client.get(f"/tenants/1/payout-batches/{broken}")).json()
    assert failed["status"] == "FAILED"
    assert "FileNotFoundError" in failed["last_error"]
    assert (await client.post(f"/tenants/2/payout-batches/{broken}/retry")).status_code == 404
    assert (await client.post(f"/tenants/1/payout-batches/{healthy}/retry")).status_code == 409
    assert (await client.get(f"/tenants/1/payout-batches/{healthy}")).json()[
        "status"
    ] == "COMPLETED"


async def test_upload_idempotency(client, upload, settings):
    before = len(upload_files(settings))
    key = {"Idempotency-Key": "k1"}
    first = await upload(f"a,1001,100,{T1}", **key)
    again = await upload(f"a,1001,100,{T1}", **key)
    assert again.content == first.content
    assert (await upload(f"a,1001,101,{T1}", **key)).status_code == 409
    assert (await upload(f"a,1001,101,{T1}", tenant=2, **key)).status_code == 202
    assert len((await client.get("/tenants/1/payout-batches")).json()) == 1
    assert len(upload_files(settings)) == before + 2


async def test_rejected_uploads(client, upload):
    url = "/tenants/1/payout-batches"
    csv = {"content-type": "text/csv"}
    assert (await upload(f"a,1001,100,{T1}", tenant=99)).status_code == 404
    assert (await client.post(url, content=b"", headers=csv)).status_code == 400
    assert (await client.post(url, content=b"a,b\n1,2\n", headers=csv)).status_code == 400
    assert (await upload()).json()["error"]["code"] == "EMPTY_CSV"
    raw = f"external_ref,recipient_account_id,amount_cents,updated_at\na,1001,100,{T1}"
    accepted = await client.post(url, content=raw.encode(), headers=csv)
    assert (accepted.status_code, accepted.json()["total_rows"]) == (202, 1)


async def test_row_limit(client, upload, settings, monkeypatch):
    monkeypatch.setattr(settings, "max_batch_rows", 3)
    assert (await upload(*(f"r{n},1001,1,{T1}" for n in range(3)))).status_code == 202
    assert (await upload(*(f"r{n},1001,1,{T1}" for n in range(4)))).status_code == 413


async def test_failed_batch_resumes_where_it_stopped(
    ctx, client, upload, worker, monkeypatch, assert_books_balance
):
    batch_id = (await upload(*(f"r{n},1001,100,{T1}" for n in range(30)))).json()["id"]
    await worker.run_once()
    await worker.run_once()  # one ingest chunk, one of two settle chunks

    async def broken(*_):
        raise RuntimeError("boom")

    with monkeypatch.context() as patch:
        patch.setattr("pulsepay.workers.batch_worker.settle_chunk", broken)
        for _ in range(ctx.settings.batch_max_failures):
            await worker.run_once()
            async with ctx.db.connection() as conn:
                await conn.execute("UPDATE payout_batches SET next_run_at = now()")
    url = f"/tenants/1/payout-batches/{batch_id}"
    assert (await client.get(url)).json()["status"] == "FAILED"
    assert (await client.post(f"{url}/retry")).json()["status"] == "SETTLING"
    while await worker.run_once():
        pass
    batch = (await client.get(url)).json()
    assert (batch["status"], batch["payouts_settled"]) == ("COMPLETED", 30)
    assert (await client.get("/accounts/101")).json()["balance_cents"] == 50_000_000_000 - 3_000
    await assert_books_balance()


async def test_contention_never_fails_a_batch(ctx, client, upload, worker, monkeypatch):
    batch_id = (await upload(f"a,1001,100,{T1}")).json()["id"]

    async def contended(*_):
        raise asyncpg.LockNotAvailableError("lock timeout")

    with monkeypatch.context() as patch:
        patch.setattr("pulsepay.workers.batch_worker.ingest_chunk", contended)
        for _ in range(ctx.settings.batch_max_failures + 2):
            await worker.run_once()
            async with ctx.db.connection() as conn:
                await conn.execute("UPDATE payout_batches SET next_run_at = now()")
    while await worker.run_once():
        pass
    assert (await client.get(f"/tenants/1/payout-batches/{batch_id}")).json()[
        "status"
    ] == "COMPLETED"


async def test_unreadable_file_does_not_hold_up_other_tenants(client, upload, worker, settings):
    broken = (await upload(f"a,1001,100,{T1}")).json()["id"]
    path = batches.batch_path(settings.upload_dir, broken)
    path.unlink()
    path.mkdir()  # reading it raises an OSError that is not FileNotFoundError
    healthy = (await upload(f"a,1001,100,{T1}", tenant=2)).json()["id"]
    while await worker.run_once():
        pass
    path.rmdir()
    assert (await client.get(f"/tenants/2/payout-batches/{healthy}")).json()[
        "status"
    ] == "COMPLETED"
    assert (
        "IsADirectory"
        in (await client.get(f"/tenants/1/payout-batches/{broken}")).json()["last_error"]
    )


async def test_sweep_removes_only_old_orphans(ctx, upload, settings):
    queued = batches.batch_path(settings.upload_dir, (await upload(f"a,1001,1,{T1}")).json()["id"])
    old, recent = settings.upload_dir / "old.csv", settings.upload_dir / "recent.csv"
    for path in (old, recent):
        path.write_text("x")
    for path in (old, queued):
        os.utime(path, (0, 0))
    await batches.sweep_files(ctx.db, settings.upload_dir)
    assert (old.exists(), recent.exists(), queued.exists()) == (False, True, True)
    recent.unlink()
