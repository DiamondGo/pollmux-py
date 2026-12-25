"""pollmux client: a reliable byte stream over HTTP (conformance levels L0, L1).

Batch upload and download (§9) are always available; streamed download (§11)
is used when prefer_stream is set and the server offers it. Everything else
the server might offer is declined by not asking for it, which every server
supports (§18).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, field
from typing import Callable

import httpx

from .protocol import (
    FRAME_DATA,
    FRAME_END,
    FRAME_GONE,
    FRAME_HEARTBEAT,
    HEADER_LOCAL_HEALTH,
    HEADER_RECEIVE_ONLY,
    HEADER_SEND_ONLY,
    PROTOCOL_VERSION,
    ConnectResponse,
    FrameDecoder,
    Limits,
    ProtocolError,
    ProtocolVersionError,
)

log = logging.getLogger("pollmux")

DEFAULT_PATH_PREFIX = "/tunnel"
DEFAULT_COALESCE_WINDOW = 0.002
DEFAULT_POLL_GRACE = 10.0
DEFAULT_SEND_TIMEOUT = 15.0
DEFAULT_DIAL_TIMEOUT = 10.0
DEFAULT_DELETE_TIMEOUT = 5.0
STREAM_IDLE_GRACE = 10.0


class ConnectError(Exception):
    """The server refused the connect."""

    def __init__(self, status: int, body: str = "") -> None:
        super().__init__(f"pollmux: connect failed with status {status}: {body[:200]}")
        self.status = status
        self.body = body


class Unauthorized(ConnectError):
    """Authentication was rejected (401, or a 3xx redirect, §4.3)."""


class TransportFailed(Exception):
    """The transport failed; the session cannot carry more bytes."""


@dataclass
class Connector:
    """Dials a pollmux server and returns a Conn.

    The server's limits override anything here that would be more
    aggressive than the server allows (§7).
    """

    base_url: str
    path_prefix: str = DEFAULT_PATH_PREFIX
    auth_token: str | None = None
    meta: dict[str, str] = field(default_factory=dict)
    prefer_stream: bool = False
    poll_interval: float = 0.0
    coalesce_window: float = DEFAULT_COALESCE_WINDOW
    max_send_chunk: int = 0
    verify: bool = True
    local_health: Callable[[], bool] | None = None

    def _url(self, path: str) -> str:
        return self.base_url.rstrip("/") + "/" + self.path_prefix.strip("/") + path

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.auth_token}"} if self.auth_token else {}

    async def connect(self) -> Conn:
        http = httpx.AsyncClient(
            follow_redirects=False,
            verify=self.verify,
            timeout=httpx.Timeout(DEFAULT_SEND_TIMEOUT, connect=DEFAULT_DIAL_TIMEOUT),
        )
        try:
            body: dict = {"protocol_version": PROTOCOL_VERSION, "meta": dict(self.meta)}
            if self.prefer_stream:
                body["prefer_stream_mode"] = True
            resp = await http.post(self._url("/connect"), json=body, headers=self._headers())
            if resp.status_code == 426:
                raise ProtocolVersionError(resp.text)
            if resp.status_code == 401 or 300 <= resp.status_code < 400:
                raise Unauthorized(resp.status_code, resp.text)
            if resp.status_code != 200:
                raise ConnectError(resp.status_code, resp.text)
            cr = ConnectResponse.from_json(resp.json())
            try:
                cr.validate()
                lim = cr.limits
                if lim.poll_timeout_ms / 1000 + self.poll_interval >= lim.session_timeout_ms / 1000:
                    raise ProtocolError("poll_timeout + poll_interval must stay below session_timeout")
            except Exception:
                await _delete(http, self._url(f"/{cr.session_id}"), self._headers())
                raise
        except BaseException:
            await http.aclose()
            raise
        conn = Conn(self, http, cr)
        conn._start()
        return conn


async def _delete(http: httpx.AsyncClient, url: str, headers: dict[str, str]) -> None:
    with contextlib.suppress(Exception):
        await http.delete(url, headers=headers, timeout=DEFAULT_DELETE_TIMEOUT)


class Conn:
    """A pollmux session seen from the client: an ordered byte stream.

    read() returns b"" once the session has ended. transport_failed is set
    when the session ended for any reason other than close() — the server
    closed it, or the HTTP transport failed — so callers can tell "the link
    broke" from "I closed it" (§19).
    """

    def __init__(self, connector: Connector, http: httpx.AsyncClient, cr: ConnectResponse) -> None:
        self._c = connector
        self._http = http
        self.response = cr
        self.transport_failed = asyncio.Event()
        self._recv = bytearray()
        self._recv_ready = asyncio.Event()
        self._send = bytearray()
        self._send_ready = asyncio.Event()
        self._ended = False
        self._closing = False
        self._tasks: list[asyncio.Task] = []
        self._poll_url = connector._url(f"/{cr.session_id}/poll")
        max_send = cr.limits.max_send_bytes
        if connector.max_send_chunk > 0:
            max_send = min(max_send, connector.max_send_chunk)
        self._max_send = max_send

    @property
    def session_id(self) -> str:
        return self.response.session_id

    @property
    def limits(self) -> Limits:
        return self.response.limits

    @property
    def meta(self) -> dict[str, str]:
        return self.response.meta

    def _start(self) -> None:
        download = self._stream_download if self.response.stream_download else self._batch_download
        self._tasks = [
            asyncio.create_task(self._run(download()), name="pollmux-download"),
            asyncio.create_task(self._run(self._batch_upload()), name="pollmux-upload"),
        ]

    async def _run(self, coro) -> None:
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if not self._closing:
                log.debug("pollmux: transport failed: %s", e)
            self._end(failed=True)

    def _end(self, failed: bool) -> None:
        if self._ended:
            return
        self._ended = True
        if failed and not self._closing:
            self.transport_failed.set()
        self._recv_ready.set()
        self._send_ready.set()
        for t in self._tasks:
            if t is not asyncio.current_task():
                t.cancel()

    def _deliver(self, data: bytes) -> None:
        if data:
            self._recv += data
            self._recv_ready.set()

    def _headers(self, **extra: str) -> dict[str, str]:
        h = self._c._headers()
        h.update(extra)
        return h

    def _gone(self, status: int) -> None:
        raise TransportFailed(f"session ended with status {status}")

    # ---- application side ----

    async def read(self, n: int = 65536) -> bytes:
        while not self._recv:
            if self._ended:
                return b""
            self._recv_ready.clear()
            await self._recv_ready.wait()
        data = bytes(self._recv[:n])
        del self._recv[:n]
        return data

    async def write(self, data: bytes) -> int:
        if self._ended or self._closing:
            raise TransportFailed("connection closed")
        self._send += data
        self._send_ready.set()
        return len(data)

    async def close(self) -> None:
        """End the session: stop the transport and DELETE it (§15.1)."""
        if self._closing:
            return
        self._closing = True
        self._end(failed=False)
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await _delete(self._http, self._c._url(f"/{self.session_id}"), self._c._headers())
        await self._http.aclose()

    @property
    def closed(self) -> bool:
        return self._ended

    # ---- transport ----

    def _download_headers(self) -> dict[str, str]:
        h = self._headers(**{HEADER_RECEIVE_ONLY: "true"})
        if self._c.local_health is not None:
            h[HEADER_LOCAL_HEALTH] = "ok" if self._c.local_health() else "down"
        return h

    async def _batch_download(self) -> None:
        limit = self.response.poll_buffer_bytes
        timeout = httpx.Timeout(
            self.limits.poll_timeout_ms / 1000 + DEFAULT_POLL_GRACE, connect=DEFAULT_DIAL_TIMEOUT
        )
        while True:
            async with self._http.stream(
                "POST", self._poll_url, headers=self._download_headers(), timeout=timeout
            ) as resp:
                if resp.status_code == 200:
                    body = bytearray()
                    async for chunk in resp.aiter_bytes():
                        body += chunk
                        if len(body) > limit:
                            raise ProtocolError("poll response exceeds poll_buffer_bytes")
                    self._deliver(bytes(body))
                    continue
                if resp.status_code != 204:
                    self._gone(resp.status_code)
            if self._c.poll_interval > 0:
                await asyncio.sleep(self._c.poll_interval)

    async def _stream_download(self) -> None:
        lim = self.limits
        idle = lim.heartbeat_interval_ms / 1000 + STREAM_IDLE_GRACE
        timeout = httpx.Timeout(idle, connect=DEFAULT_DIAL_TIMEOUT)
        while True:
            async with self._http.stream(
                "POST", self._poll_url, headers=self._download_headers(), timeout=timeout
            ) as resp:
                if resp.status_code != 200:
                    self._gone(resp.status_code)
                dec = FrameDecoder(self.response.poll_buffer_bytes)
                ended = False
                async for chunk in resp.aiter_bytes():
                    for f in dec.feed(chunk):
                        if f.type == FRAME_DATA:
                            self._deliver(f.data)
                        elif f.type == FRAME_HEARTBEAT:
                            pass
                        elif f.type == FRAME_END:
                            ended = True
                            break
                        elif f.type == FRAME_GONE:
                            self._gone(410)
                        else:
                            raise ProtocolError(f"unexpected frame type {f.type:#x} on download")
                    if ended:
                        break
                if not ended and not dec.at_boundary:
                    raise ProtocolError("stream leg ended mid-frame")

    async def _batch_upload(self) -> None:
        timeout = httpx.Timeout(DEFAULT_SEND_TIMEOUT, connect=DEFAULT_DIAL_TIMEOUT)
        headers = self._headers(
            **{HEADER_SEND_ONLY: "true", "Content-Type": "application/octet-stream"}
        )
        burst = False
        while True:
            if not self._send:
                burst = False
                self._send_ready.clear()
                await self._send_ready.wait()
                if self._ended:
                    return
                continue
            if not burst and self._c.coalesce_window > 0:
                await asyncio.sleep(self._c.coalesce_window)
            burst = True
            chunk = bytes(self._send[: self._max_send])
            resp = await self._http.post(self._poll_url, content=chunk, headers=headers, timeout=timeout)
            if resp.status_code not in (200, 204):
                self._gone(resp.status_code)
            del self._send[: len(chunk)]
