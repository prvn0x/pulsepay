import asyncio
from collections import Counter

from tests.integration.conftest import new_key


def body(source: int, target: int, amount: int) -> dict[str, int]:
    return {"from_account_id": source, "to_account_id": target, "amount_cents": amount}


async def balance(client, account: int) -> int:
    return (await client.get(f"/accounts/{account}")).json()["balance_cents"]


async def test_transfer_moves_money(client, assert_books_balance):
    response = await client.post("/transfers", json=body(1001, 1002, 250), headers=new_key())
    assert response.status_code == 201
    assert await balance(client, 1001) == 99_750
    assert await balance(client, 1002) == 100_250
    await assert_books_balance()


async def test_same_key_same_payload_returns_the_original(client):
    key = new_key()
    first = await client.post("/transfers", json=body(1001, 1002, 250), headers=key)
    second = await client.post("/transfers", json=body(1001, 1002, 250), headers=key)
    assert (second.status_code, second.content) == (first.status_code, first.content)
    assert second.headers["idempotent-replayed"] == "true"
    assert await balance(client, 1001) == 99_750


async def test_same_key_different_payload_conflicts(client):
    key = new_key()
    await client.post("/transfers", json=body(1001, 1002, 250), headers=key)
    for changed in (body(1001, 1002, 251), body(1003, 1002, 250), body(1001, 1003, 250)):
        assert (await client.post("/transfers", json=changed, headers=key)).status_code == 409
    assert await balance(client, 1001) == 99_750


async def test_concurrent_retries_move_money_once(client):
    key = new_key()
    responses = await asyncio.gather(
        *(client.post("/transfers", json=body(1001, 1002, 100), headers=key) for _ in range(30))
    )
    assert {r.status_code for r in responses} == {201}
    assert len({r.json()["id"] for r in responses}) == 1
    assert await balance(client, 1001) == 99_900


async def test_rejection_is_replayed_even_after_funds_arrive(client):
    key = new_key()
    first = await client.post("/transfers", json=body(1001, 1002, 100_001), headers=key)
    assert first.status_code == 422
    assert first.json()["error"]["code"] == "INSUFFICIENT_FUNDS"
    await client.post("/transfers", json=body(1003, 1001, 500), headers=new_key())
    again = await client.post("/transfers", json=body(1001, 1002, 100_001), headers=key)
    assert (again.status_code, again.content) == (422, first.content)


async def test_opposing_transfers_do_not_deadlock_or_lose_money(client, assert_books_balance):
    responses = await asyncio.gather(
        *(
            client.post(
                "/transfers",
                json=body(1001, 1002, 7) if n % 2 else body(1002, 1001, 7),
                headers=new_key(),
            )
            for n in range(100)
        )
    )
    assert Counter(r.status_code for r in responses) == {201: 100}
    assert await balance(client, 1001) == 100_000
    await assert_books_balance()


async def test_concurrent_spending_cannot_overdraw(client, assert_books_balance):
    responses = await asyncio.gather(
        *(
            client.post("/transfers", json=body(1001, 1002, 30_000), headers=new_key())
            for _ in range(20)
        )
    )
    assert Counter(r.status_code for r in responses) == {201: 3, 422: 17}
    assert await balance(client, 1001) == 10_000
    await assert_books_balance()


async def test_invalid_requests(client):
    ok = body(1001, 1002, 1)
    assert (await client.post("/transfers", json=ok)).status_code == 400
    for bad in (
        {**ok, "amount_cents": 0},
        {**ok, "amount_cents": -1},
        {**ok, "amount_cents": 1.5},
        {**ok, "amount_cents": "1"},
        {**ok, "amount_cents": True},
        {**ok, "to_account_id": 1001},
        {**ok, "to_account_id": 1},
        {**ok, "from_account_id": 1},
        {**ok, "extra": 1},
    ):
        response = await client.post("/transfers", json=bad, headers=new_key())
        assert response.status_code == 422, bad
    missing = await client.post("/transfers", json=body(1001, 9_999, 1), headers=new_key())
    assert missing.status_code == 404


async def test_opposing_transfers_simulation(client):
    result = (
        await client.post(
            "/simulations/opposing-transfers", json={"account_a": 101, "account_b": 102}
        )
    ).json()
    assert result["responses"] == {"201": 50}
    assert result["before"] == result["after"]


async def test_rejecting_an_escrow_transfer_never_waits_for_the_escrow(ctx, client):
    """Settlement locks the escrow last; a transfer locking it first would deadlock with it."""
    async with ctx.db.connection() as conn, conn.transaction():
        await conn.execute("SELECT 1 FROM accounts WHERE id = 1 FOR UPDATE")
        async with asyncio.timeout(2):
            response = await client.post("/transfers", json=body(1001, 1, 5), headers=new_key())
    assert response.json()["error"]["code"] == "ESCROW_ACCOUNT"
