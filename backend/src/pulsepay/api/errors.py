import logging

import asyncpg
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from pulsepay.core.db import RETRYABLE, UNAVAILABLE
from pulsepay.core.errors import AppError

logger = logging.getLogger(__name__)


async def _app_error(_: Request, exc: AppError) -> JSONResponse:
    return JSONResponse(exc.body(), status_code=exc.status)


async def _invalid(_: Request, exc: RequestValidationError) -> JSONResponse:
    details = [{"field": ".".join(map(str, e["loc"])), "message": e["msg"]} for e in exc.errors()]
    body = {"error": {"code": "INVALID_REQUEST", "message": "Request is not valid"}}
    body["error"]["details"] = jsonable_encoder(details)
    return JSONResponse(body, status_code=422)


async def _unavailable(_: Request, exc: Exception) -> JSONResponse:
    logger.warning("request shed", extra={"reason": f"{type(exc).__name__}: {exc}"})
    body = {"error": {"code": "TEMPORARILY_UNAVAILABLE", "message": "Please retry"}}
    return JSONResponse(body, status_code=503, headers={"Retry-After": "1"})


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(AppError, _app_error)  # type: ignore[arg-type]
    app.add_exception_handler(RequestValidationError, _invalid)  # type: ignore[arg-type]
    for error in (
        TimeoutError,  # no free connection within the acquire timeout
        asyncpg.LockNotAvailableError,
        asyncpg.QueryCanceledError,
        *RETRYABLE,
        *UNAVAILABLE,
    ):
        app.add_exception_handler(error, _unavailable)
