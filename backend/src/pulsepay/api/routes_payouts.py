import uuid
from collections.abc import AsyncIterator
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, Path, Query, Request, Response
from fastapi.responses import StreamingResponse
from starlette.datastructures import UploadFile

from pulsepay.api.context import Context
from pulsepay.api.routes_money import stored
from pulsepay.core.errors import AppError, PayloadTooLarge
from pulsepay.services import batches, payouts
from pulsepay.services.accounts import require_tenant
from pulsepay.services.idempotency import validate_key

router = APIRouter(prefix="/tenants/{tenant_id}", tags=["payouts"])

TenantId = Annotated[int, Path(gt=0, lt=2**63)]

_UPLOAD_DOCS = {
    "requestBody": {
        "required": True,
        "content": {
            "multipart/form-data": {
                "schema": {
                    "type": "object",
                    "required": ["file"],
                    "properties": {"file": {"type": "string", "format": "binary"}},
                }
            },
            "text/csv": {"schema": {"type": "string", "format": "binary"}},
        },
    }
}


async def _read_file(file: UploadFile) -> AsyncIterator[bytes]:
    while chunk := await file.read(256 * 1024):
        yield chunk


@router.post("/payout-batches", status_code=202, openapi_extra=_UPLOAD_DOCS)
async def upload_batch(
    request: Request,
    tenant_id: TenantId,
    ctx: Context,
    idempotency_key: Annotated[str | None, Header()] = None,
) -> Response:
    """Accept a payout CSV, as a multipart `file` field or as a raw `text/csv` body.

    The file is stored and queued; follow progress on the returned batch. `Idempotency-Key`
    is optional because re-uploading a file never pays an `external_ref` twice.
    """
    key = validate_key(idempotency_key) if idempotency_key is not None else None
    content_type = request.headers.get("content-type", "")

    if not content_type.startswith("multipart/form-data"):
        return stored(
            await batches.create_batch(
                ctx.db,
                ctx.settings,
                tenant_id=tenant_id,
                file_name="upload.csv",
                chunks=request.stream(),
                key=key,
            )
        )

    # The multipart parser spools to disk before we see a byte, so the size is checked first.
    length = request.headers.get("content-length", "")
    if not length.isdigit():
        raise AppError("Content-Length is required", code="LENGTH_REQUIRED", status=411)
    if int(length) > ctx.settings.max_upload_bytes + 64 * 1024:
        raise PayloadTooLarge(f"File exceeds {ctx.settings.max_upload_bytes} bytes")
    async with request.form(max_files=1, max_fields=5) as form:
        file = form.get("file")
        if not isinstance(file, UploadFile):
            raise AppError("Multipart field `file` is required", code="FILE_REQUIRED")
        return stored(
            await batches.create_batch(
                ctx.db,
                ctx.settings,
                tenant_id=tenant_id,
                file_name=file.filename or "upload.csv",
                chunks=_read_file(file),
                key=key,
            )
        )


@router.get("/payout-batches")
async def list_batches(
    tenant_id: TenantId, ctx: Context, limit: Annotated[int, Query(ge=1, le=100)] = 10
) -> list[dict[str, Any]]:
    async with ctx.db.connection() as conn:
        await require_tenant(conn, tenant_id)
        return await batches.list_batches(conn, tenant_id, limit)


@router.get("/payout-batches/{batch_id}")
async def get_batch(tenant_id: TenantId, batch_id: uuid.UUID, ctx: Context) -> dict[str, Any]:
    async with ctx.db.connection() as conn:
        return await batches.get_batch(conn, tenant_id, batch_id)


@router.post("/payout-batches/{batch_id}/retry", status_code=202)
async def retry_batch(tenant_id: TenantId, batch_id: uuid.UUID, ctx: Context) -> dict[str, Any]:
    """Resume a batch that stopped with status FAILED. Nothing already paid is paid again."""
    async with ctx.db.connection() as conn:
        return await batches.retry_batch(conn, tenant_id, batch_id)


@router.get("/payout-batches/{batch_id}/errors.csv")
async def get_batch_errors(
    tenant_id: TenantId, batch_id: uuid.UUID, ctx: Context
) -> StreamingResponse:
    """Every row that was not applied, with its line number, a code and the original text."""
    async with ctx.db.connection() as conn:
        await batches.get_batch(conn, tenant_id, batch_id)
    return StreamingResponse(
        batches.error_report(ctx.db, batch_id),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="errors-{batch_id}.csv"'},
    )


@router.get("/payouts")
async def list_payouts(
    tenant_id: TenantId,
    ctx: Context,
    cursor: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    status: Literal["CREATED", "SETTLED", "FAILED"] | None = None,
) -> dict[str, Any]:
    """Newest first. Pass `next_cursor` back as `cursor` until it is null."""
    async with ctx.db.connection() as conn:
        await require_tenant(conn, tenant_id)
        return await payouts.list_payouts(
            conn, tenant_id, cursor=cursor, limit=limit, status=status
        )


@router.get("/analytics")
async def get_analytics(tenant_id: TenantId, ctx: Context) -> dict[str, Any]:
    """Volume, failure rate and top recipients for the last 24 hours, as of `generated_at`."""

    async def load() -> dict[str, Any]:
        async with ctx.db.connection() as conn:
            await require_tenant(conn, tenant_id)
            return await payouts.load_analytics(conn, tenant_id)

    entry = await ctx.cache.get(f"analytics:{tenant_id}", load)
    return {**entry["data"], "generated_at": entry["at"]}
