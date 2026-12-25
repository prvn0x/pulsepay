import asyncio

T1 = "2026-12-01T10:00:00Z"


async def test_paging_is_stable_while_a_batch_is_ingested(client, process):
    await process(*(f"old{n},1001,100,{T1}" for n in range(300)))
    seen: list[str] = []
    cursor, page_no = None, 0
    while True:
        params = {"limit": 40, **({"cursor": cursor} if cursor else {})}
        page = (await client.get("/tenants/1/payouts", params=params)).json()
        seen += [p["external_ref"] for p in page["items"]]
        await process(*(f"new{page_no}-{n},1001,100,{T1}" for n in range(60)))
        cursor, page_no = page["next_cursor"], page_no + 1
        if cursor is None:
            break
    assert len(seen) == len(set(seen)) == 300
    assert set(seen) == {f"old{n}" for n in range(300)}


async def test_filters_tenancy_and_bad_input(client, process):
    await process(f"big,1001,5000001,{T1}", f"small,1001,100,{T1}", tenant=3)
    failed = (await client.get("/tenants/3/payouts?status=FAILED")).json()["items"]
    assert [p["external_ref"] for p in failed] == ["big"]
    assert (await client.get("/tenants/1/payouts")).json()["items"] == []
    assert (await client.get("/tenants/99/payouts")).status_code == 404
    assert (await client.get("/tenants/1/payouts?cursor=nope")).status_code == 400
    assert (await client.get("/tenants/1/payouts?status=OTHER")).status_code == 422


async def test_analytics_totals_and_ranking(client, process):
    await process(*(f"r{n},{1001 + n % 12},{(n % 12 + 1) * 100},{T1}" for n in range(60)))
    result = (await client.get("/tenants/1/analytics")).json()
    assert result["total_volume_cents"] == sum((n % 12 + 1) * 100 for n in range(60))
    assert (result["settled_count"], result["failure_rate"]) == (60, 0.0)
    top = result["top_recipients"]
    assert [r["recipient_account_id"] for r in top] == list(range(1012, 1002, -1))
    assert top[0]["volume_cents"] == 6_000


async def test_hundred_refreshes_cost_one_database_load(ctx, client):
    before = ctx.cache.loads
    responses = await asyncio.gather(*(client.get("/tenants/1/analytics") for _ in range(100)))
    assert {r.status_code for r in responses} == {200}
    assert ctx.cache.loads - before == 1


async def test_unknown_tenant_is_not_cached_as_a_result(client):
    assert (await client.get("/tenants/99/analytics")).status_code == 404


async def test_operational_endpoints(client):
    assert (await client.get("/readyz")).json() == {"status": "ready"}
    assert "pulsepay_http_requests_total" in (await client.get("/metrics")).text
