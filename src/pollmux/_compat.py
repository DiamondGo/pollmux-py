"""asyncio helpers that behave the same on every supported Python."""

from __future__ import annotations

import asyncio
import sys
from typing import Any, Awaitable, TypeVar

T = TypeVar("T")

if sys.version_info >= (3, 11):

    async def wait_for(aw: Awaitable[T], timeout: float | None) -> T:
        """asyncio.wait_for, raising asyncio.TimeoutError."""
        async with asyncio.timeout(timeout):
            return await aw

else:

    async def wait_for(aw: Awaitable[T], timeout: float | None) -> T:
        """asyncio.wait_for without its 3.10 flaw: a cancellation arriving as
        aw completes was dropped, so a cancelled loop calling it went on."""
        task: asyncio.Future[Any] = asyncio.ensure_future(aw)
        try:
            done, _ = await asyncio.wait({task}, timeout=timeout)
        except BaseException:
            task.cancel()
            raise
        if not done:
            task.cancel()
            await asyncio.wait({task})
            raise asyncio.TimeoutError
        return task.result()
