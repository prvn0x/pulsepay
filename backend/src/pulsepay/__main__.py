"""Entry point: `python -m pulsepay {migrate,api,mock-receiver,batch-worker,webhook-worker}`."""

import argparse
import asyncio
from collections.abc import Coroutine
from typing import Any

import uvicorn
import uvloop
from fastapi import FastAPI

from pulsepay import migrate
from pulsepay.api.app import create_api, create_receiver
from pulsepay.core.config import get_settings
from pulsepay.core.logging import configure_logging
from pulsepay.workers import batch_worker, dispatcher


def _serve(app: FastAPI) -> None:
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=10,
    )


def _run(job: Coroutine[Any, Any, None]) -> None:
    with asyncio.Runner(loop_factory=uvloop.new_event_loop) as runner:
        runner.run(job)


def main() -> None:
    parser = argparse.ArgumentParser(prog="pulsepay", description=__doc__)
    parser.add_argument(
        "service", choices=["migrate", "api", "mock-receiver", "batch-worker", "webhook-worker"]
    )
    service = parser.parse_args().service
    settings = get_settings()
    configure_logging(service, settings.log_level)

    match service:
        case "migrate":
            _run(migrate.run(settings))
        case "api":
            _serve(create_api(settings))
        case "mock-receiver":
            _serve(create_receiver(settings))
        case "batch-worker":
            _run(batch_worker.main(settings))
        case "webhook-worker":
            _run(dispatcher.main(settings))


if __name__ == "__main__":
    main()
