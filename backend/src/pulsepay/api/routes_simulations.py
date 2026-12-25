import uuid
from typing import Annotated, Any

from fastapi import APIRouter
from pydantic import BaseModel, Field

from pulsepay.api.context import Context
from pulsepay.core.errors import Unprocessable
from pulsepay.services import accounts, simulations, webhooks

router = APIRouter(prefix="/simulations", tags=["simulations"])

Id = Annotated[int, Field(gt=0, lt=2**63)]


class OpposingTransfers(BaseModel):
    account_a: Id
    account_b: Id
    amount_cents: Annotated[int, Field(gt=0, le=1_000_000)] = 100
    count: Annotated[int, Field(ge=2, le=200)] = 50


class AnalyticsStorm(BaseModel):
    tenant_id: Id
    count: Annotated[int, Field(ge=1, le=500)] = 100


class WebhookBurst(BaseModel):
    slow_tenant_id: Id
    healthy_tenant_id: Id
    events_per_tenant: Annotated[int, Field(ge=1, le=1_000)] = 100


@router.post("/opposing-transfers")
async def opposing_transfers(payload: OpposingTransfers, ctx: Context) -> dict[str, Any]:
    return await simulations.opposing_transfers(
        ctx.db, payload.account_a, payload.account_b, payload.amount_cents, payload.count
    )


@router.post("/analytics-storm")
async def analytics_storm(payload: AnalyticsStorm, ctx: Context) -> dict[str, Any]:
    async with ctx.db.connection() as conn:
        await accounts.require_tenant(conn, payload.tenant_id)
    return await simulations.analytics_storm(ctx.db, ctx.cache, payload.tenant_id, payload.count)


@router.post("/webhook-burst", status_code=202)
async def webhook_burst(payload: WebhookBurst, ctx: Context) -> dict[str, Any]:
    """Sets the slow tenant's mock endpoint to a 10s delay, then queues events for both."""
    if payload.slow_tenant_id == payload.healthy_tenant_id:
        raise Unprocessable("Choose two different tenants", code="SAME_TENANT")
    return await simulations.webhook_burst(
        ctx.db,
        ctx.receiver,
        payload.slow_tenant_id,
        payload.healthy_tenant_id,
        payload.events_per_tenant,
    )


@router.get("/webhook-burst/{burst_id}")
async def burst_progress(burst_id: uuid.UUID, ctx: Context) -> list[dict[str, Any]]:
    async with ctx.db.connection() as conn:
        return await webhooks.burst_progress(conn, burst_id)
