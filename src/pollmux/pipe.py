"""An unbounded byte queue between a transport and the application side,
with the reference's BufferedPipe semantics."""

from __future__ import annotations

import asyncio
import contextlib
import enum
import logging

log = logging.getLogger("pollmux")


class Wait(enum.Enum):
    """What Pipe.wait_available found."""

    READY = "ready"
    TIMEOUT = "timeout"
    CLOSED = "closed"
    INTERRUPTED = "interrupted"


class Pipe:
    """Writes never block: what bounds a pipe is yamux flow control upstream."""

    def __init__(self) -> None:
        self._buf = bytearray()
        self.closed = False
        self._intr = False
        self._waiters: list[asyncio.Future] = []
        self.hi_water = 0
        self._warn_at = 0
        self._label = ""

    def watch_high_water(self, threshold: int, label: str) -> None:
        """Log one warning the first time threshold bytes are buffered at once."""
        self._warn_at = threshold
        self._label = label

    def _wake(self) -> None:
        for f in self._waiters:
            if not f.done():
                f.set_result(None)
        self._waiters.clear()

    async def _wait(self, timeout: float | None) -> None:
        f = asyncio.get_running_loop().create_future()
        self._waiters.append(f)
        try:
            await asyncio.wait({f}, timeout=timeout)
        finally:
            if not f.done():
                f.cancel()
                with contextlib.suppress(ValueError):
                    self._waiters.remove(f)

    def write(self, data: bytes) -> bool:
        """Queue data; False once the pipe is closed."""
        if self.closed:
            return False
        if data:
            self._buf += data
            n = len(self._buf)
            if n > self.hi_water:
                if self._warn_at and self.hi_water < self._warn_at <= n:
                    log.warning(
                        "pollmux: buffered pipe passed its high-water threshold: %s buffered %d bytes (threshold %d)",
                        self._label,
                        n,
                        self._warn_at,
                    )
                self.hi_water = n
            self._wake()
        return True

    def close(self) -> None:
        self.closed = True
        self._wake()

    def interrupt(self) -> None:
        """Make the current or next wait_available return INTERRUPTED.
        Level-triggered; a spurious one is harmless."""
        self._intr = True
        self._wake()

    def __len__(self) -> int:
        return len(self._buf)

    def take(self, n: int) -> bytes:
        data = bytes(self._buf[:n])
        del self._buf[:n]
        return data

    async def read(self, n: int) -> bytes:
        """Up to n bytes; b"" once closed and drained."""
        while not self._buf:
            if self.closed:
                return b""
            await self._wait(None)
        return self.take(n)

    async def wait_available(self, n: int, timeout: float, coalesce: float) -> Wait:
        """Wait up to timeout for the first byte, then up to coalesce for more
        unless n bytes are already there. A pending interrupt wins over
        buffered data; one arriving during the coalesce wait cuts it short
        and is reported by the next call."""
        if self._intr:
            self._intr = False
            return Wait.INTERRUPTED
        loop = asyncio.get_running_loop()
        if not self._buf:
            deadline = loop.time() + timeout
            while not self._buf and not self.closed and not self._intr:
                left = deadline - loop.time()
                if left <= 0:
                    return Wait.TIMEOUT
                await self._wait(left)
            if not self._buf:
                if self.closed:
                    return Wait.CLOSED
                self._intr = False
                return Wait.INTERRUPTED
        deadline = loop.time() + coalesce
        while len(self._buf) < n and not self.closed and not self._intr:
            left = deadline - loop.time()
            if left <= 0:
                break
            await self._wait(left)
        return Wait.READY

    async def read_available(self, n: int, timeout: float, coalesce: float) -> bytes | None:
        """wait_available and take: None once closed and drained, b"" after
        timeout or an interrupt."""
        w = await self.wait_available(n, timeout, coalesce)
        if w is Wait.READY:
            return self.take(n)
        if w is Wait.CLOSED:
            return None
        return b""
