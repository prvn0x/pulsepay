from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, Path, Query, Request
from pydantic import BaseModel

from pulsepay.api.context import Context
from pulsepay.core.errors import PayloadTooLarge
from pulsepay.services import webhooks
from pulsepay.services.accounts import require_tenant
from pulsepay.services.mock_receiver import Mode

TenantId = Annotated[int, Path(gt=0, lt=2**63)]
_MAX_EVENT_BYTES = 64 * 1024

router = APIRouter(prefix="/tenants/{tenant_id}/webhooks", tags=["webhooks"])
receiver_router = APIRouter(prefix="/mock-webhook/{tenant_id}", tags=["mock receiver"])


@router.get("/stats")
async def get_stats(tenant_id: TenantId, ctx: Context) -> dict[str, Any]:
    async with ctx.db.connection() as conn:
        await require_tenant(conn, tenant_id)
        return await webhooks.delivery_stats(conn, ctx.redis, tenant_id)


@router.get("/events")
async def list_events(
    tenant_id: TenantId,
    ctx: Context,
    status: Literal["DEAD", "PENDING"] = "DEAD",
    before: Annotated[int | None, Query(gt=0, lt=2**63)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    """Inspect permanently failed (`DEAD`) or waiting (`PENDING`) events."""
    async with ctx.db.connection() as conn:
        await require_tenant(conn, tenant_id)
        return await webhooks.list_events(
            conn, tenant_id, status=status, before=before, limit=limit
        )


@router.post("/events/{event_id}/replay", status_code=202)
async def replay_event(
    tenant_id: TenantId, event_id: Annotated[int, Path(gt=0, lt=2**63)], ctx: Context
) -> dict[str, Any]:
    async with ctx.db.connection() as conn:
        return await webhooks.replay(conn, tenant_id, event_id)


@router.post("/events/replay-all", status_code=202)
async def replay_all(tenant_id: TenantId, ctx: Context) -> dict[str, int]:
    """Replay up to 1,000 dead events, oldest first."""
    async with ctx.db.connection() as conn:
        await require_tenant(conn, tenant_id)
        return {"replayed": await webhooks.replay_all(conn, tenant_id)}


class ModeRequest(BaseModel):
    mode: Mode


@receiver_router.post("")
async def receive(
    tenant_id: TenantId,
    request: Request,
    ctx: Context,
    x_pulsepay_signature: Annotated[str, Header()] = "",
) -> dict[str, Any]:
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > _MAX_EVENT_BYTES:
            raise PayloadTooLarge("Event is too large")
    return await ctx.receiver.receive(tenant_id, bytes(body), x_pulsepay_signature)


@receiver_router.get("")
async def receiver_stats(tenant_id: TenantId, ctx: Context) -> dict[str, Any]:
    return await ctx.receiver.stats(tenant_id)


@receiver_router.put("/mode")
async def set_mode(tenant_id: TenantId, payload: ModeRequest, ctx: Context) -> dict[str, str]:
    await ctx.receiver.set_mode(tenant_id, payload.mode)
    return {"mode": payload.mode}


@receiver_router.get("/payouts/{payout_id}")
async def receiver_payout(
    tenant_id: TenantId, payout_id: Annotated[int, Path(gt=0, lt=2**63)], ctx: Context
) -> dict[str, Any]:
    """The state this receiver ended up with, kept for 15 minutes."""
    return await ctx.receiver.payout_state(tenant_id, payout_id)
