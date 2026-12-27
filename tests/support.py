"""Helpers shared by the in-process and interop tests."""

from __future__ import annotations

import asyncio
import contextlib
import random
from urllib.parse import urlsplit

from pollmux import Connector


async def echo_check(conn, total, piece):
    data = random.Random(total).randbytes(total)

    async def writer():
        for i in range(0, total, piece):
            await conn.write(data[i : i + piece])

    async def reader():
        got = bytearray()
        while len(got) < total:
            chunk = await conn.read()
            assert chunk, f"ended after {len(got)} bytes"
            got += chunk
        return bytes(got)

    _, got = await asyncio.gather(writer(), reader())
    assert got == data


class KillProxy:
    """A TCP proxy in front of a server whose kill_all() aborts every
    connection through it, as a broken network path would."""

    def __init__(self, url: str) -> None:
        u = urlsplit(url)
        self._target = (u.hostname, u.port)
        self._conns: set[asyncio.Transport] = set()
        self._server: asyncio.AbstractServer | None = None
        self.cuts = 0
        self.url = ""

    async def __aenter__(self) -> KillProxy:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        return self

    async def __aexit__(self, *exc) -> None:
        self._server.close()
        self.kill_all()

    def kill_all(self) -> None:
        if self._conns:
            self.cuts += 1
        for t in list(self._conns):
            t.abort()
        self._conns.clear()

    async def _handle(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        try:
            ur, uw = await asyncio.open_connection(*self._target)
        except OSError:
            w.transport.abort()
            return
        pair = (w.transport, uw.transport)
        self._conns.update(pair)

        async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            with contextlib.suppress(Exception):
                while data := await src.read(1 << 16):
                    dst.write(data)
                    await dst.drain()
            dst.transport.abort()

        await asyncio.gather(pipe(r, uw), pipe(ur, w))
        self._conns.difference_update(pair)


# (name, Connector options, the transport a resumable server negotiates)
RESUMABLE_CASES = [
    ("websocket", {"prefer_websocket": True}, "websocket"),
    ("stream", {"prefer_stream": True, "upload_stream_preference": "stream"}, "stream/stream"),
    ("stream_probed", {"prefer_stream": True}, "stream/stream"),
    ("stream_download", {"prefer_stream": True, "upload_stream_preference": "batch"}, "stream/batch"),
    ("batch", {"upload_stream_preference": "batch"}, "batch/batch"),
]


async def resume_survives_kills(url: str, options: dict, transport: str, cuts: int = 4) -> None:
    """Echo through a resumable session while every connection under it is
    cut, repeatedly: the bytes arrive intact over the one session."""
    async with KillProxy(url) as proxy:
        conn = await Connector(proxy.url, prefer_resume=True, **options).connect()
        assert conn.resumable, conn.response
        assert conn.transport == transport
        sid = conn.session_id

        async def killer():
            while proxy.cuts < cuts:
                await asyncio.sleep(0.4)
                proxy.kill_all()

        k = asyncio.create_task(killer())
        try:
            for _ in range(cuts + 2):
                await echo_check(conn, 256 << 10, 7000)
                if proxy.cuts >= cuts:
                    break
            await k
            await echo_check(conn, 64 << 10, 5000)
        finally:
            k.cancel()
        assert proxy.cuts >= cuts
        assert conn.session_id == sid
        assert not conn.closed and not conn.transport_failed.is_set()
        await conn.close()
