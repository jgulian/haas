"""Bounded polling for the SDK tests, so a condition that never holds fails the test instead of
hanging it. Start at `eventually`."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


async def eventually(
    probe: Callable[[], Awaitable[T | None]], what: str, timeout: float = 10.0
) -> T:
    """Polls `probe` until it returns something other than None, and returns that. Fails,
    naming `what` was awaited, once `timeout` seconds pass first."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while (value := await probe()) is None:
        assert loop.time() < deadline, f"{what} did not happen within {timeout}s"
        await asyncio.sleep(0.05)
    return value
