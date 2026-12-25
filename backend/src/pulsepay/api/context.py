"""Objects shared by all requests of one API process."""

from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Request
from redis.asyncio import Redis

from pulsepay.core.cache import SingleFlightCache
from pulsepay.core.config import Settings
from pulsepay.core.db import Database
from pulsepay.services.mock_receiver import MockReceiver


@dataclass(slots=True, frozen=True)
class AppContext:
    settings: Settings
    db: Database
    redis: Redis
    cache: SingleFlightCache
    receiver: MockReceiver


def get_context(request: Request) -> AppContext:
    return request.app.state.context


Context = Annotated[AppContext, Depends(get_context)]
