"""Retrying API calls with backoff while the API is unreachable or failing with a 5xx, until a
client's `give_up_after`. Start at `retry`.
"""

import logging
from collections.abc import Awaitable, Callable
from typing import TypeVar

from tenacity import (
    AsyncRetrying,
    RetryCallState,
    RetryError,
    retry_if_exception_type,
    stop_after_delay,
    stop_never,
    wait_random_exponential,
)

from ._models import ApiUnavailable

logger = logging.getLogger("haas")

T = TypeVar("T")


class Retryable(Exception):
    """The API couldn't be reached, or failed with a 5xx; trying again may work."""


def _warn(state: RetryCallState) -> None:
    error = state.outcome.exception() if state.outcome is not None else None
    logger.warning("The API is unavailable, retrying: %s", error)


async def retry(give_up_after: float | None, attempt: Callable[[], Awaitable[T]]) -> T:
    """Runs `attempt` until it doesn't raise Retryable, with exponential backoff and full
    jitter, forever or until give_up_after seconds of failure, then raises ApiUnavailable."""
    retrying = AsyncRetrying(
        retry=retry_if_exception_type(Retryable),
        wait=wait_random_exponential(multiplier=0.5, max=30),
        stop=stop_never if give_up_after is None else stop_after_delay(give_up_after),
        before_sleep=_warn,
    )

    # Tenacity only awaits coroutine functions, and `attempt` may be a lambda returning one.
    async def call() -> T:
        return await attempt()

    try:
        return await retrying(call)
    except RetryError as error:
        raise ApiUnavailable(
            f"The API is unavailable: {error.last_attempt.exception()}"
        ) from error
