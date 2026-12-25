from typing import Annotated

from fastapi import APIRouter, Header, Path, Response
from pydantic import BaseModel, ConfigDict, Field

from pulsepay.api.context import Context
from pulsepay.core.errors import AppError
from pulsepay.domain.money import MAX_AMOUNT_CENTS
from pulsepay.services import accounts
from pulsepay.services.idempotency import StoredResponse, validate_key
from pulsepay.services.transfers import create_transfer

router = APIRouter(tags=["wallets"])

BigInt = Annotated[int, Field(strict=True, gt=0, lt=2**63)]


class TransferRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    from_account_id: BigInt
    to_account_id: BigInt
    amount_cents: Annotated[int, Field(strict=True, gt=0, le=MAX_AMOUNT_CENTS)]


def stored(response: StoredResponse) -> Response:
    return Response(
        response.body,
        status_code=response.status,
        media_type="application/json",
        headers={"Idempotent-Replayed": "true"} if response.replayed else None,
    )


@router.post("/transfers", status_code=201)
async def post_transfer(
    payload: TransferRequest,
    ctx: Context,
    idempotency_key: Annotated[str | None, Header()] = None,
) -> Response:
    """Move money between two wallets. `Idempotency-Key` is required, so retries are safe."""
    if idempotency_key is None:
        raise AppError("Idempotency-Key header is required", code="IDEMPOTENCY_KEY_REQUIRED")
    return stored(
        await create_transfer(ctx.db, key=validate_key(idempotency_key), **payload.model_dump())
    )


@router.get("/accounts/{account_id}")
async def get_account(
    ctx: Context, account_id: Annotated[int, Path(gt=0, lt=2**63)]
) -> dict[str, object]:
    async with ctx.db.connection() as conn:
        return await accounts.get_account(conn, account_id)


@router.get("/tenants")
async def get_tenants(ctx: Context) -> list[dict[str, object]]:
    async with ctx.db.connection() as conn:
        return await accounts.list_tenants(conn)


@router.get("/system/balance")
async def get_system_balance(ctx: Context) -> dict[str, object]:
    """Sum of all balances against all money funded. `drift_cents` must always be 0."""
    async with ctx.db.connection() as conn:
        return await accounts.system_balance(conn)
