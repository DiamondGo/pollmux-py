import asyncio

import pytest

from pollmux._compat import wait_for


def test_wait_for_keeps_a_cancellation_that_races_completion():
    async def main():
        inner = asyncio.get_running_loop().create_future()
        task = asyncio.ensure_future(wait_for(inner, 10))
        await asyncio.sleep(0)
        inner.set_result(1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(main())


def test_wait_for_times_out_and_cancels_the_awaitable():
    async def main():
        inner = asyncio.ensure_future(asyncio.sleep(10))
        with pytest.raises(asyncio.TimeoutError):
            await wait_for(inner, 0.01)
        assert inner.cancelled()
        assert await wait_for(asyncio.sleep(0, "ok"), 1) == "ok"

    asyncio.run(main())
