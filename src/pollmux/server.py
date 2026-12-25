"""pollmux server on aiohttp (conformance levels L0–L2, non-resumable).

Serves batch polls (§9), streamed download (§11) and streamed upload with its
probe (§12) — one switch, poll_mode="stream", offers both streamed
directions, as the reference does. WebSocket and resumable sessions are not
offered, which every client copes with (§18).

Run the aiohttp app with handler_cancellation=True (web.run_app,
web.AppRunner): a poll whose connection drops is then cancelled instead of
holding downstream bytes it can no longer deliver.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import json
import logging
import secrets
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from aiohttp import web

from .protocol import (
    FRAME_DATA,
    FRAME_END,
    FRAME_GONE,
    FRAME_HEARTBEAT,
    HEADER_SEND_ONLY,
    HEADER_SEND_STREAM,
    HEADER_SEND_STREAM_PROBE,
    POLL_MODE_BATCH,
    POLL_MODE_STREAM,
    PROTOCOL_VERSION,
    Frame,
    FrameDecoder,
    ProtocolError,
    encode_frame,
)

log = logging.getLogger("pollmux.server")

DEFAULT_POLL_TIMEOUT = 30.0
DEFAULT_SESSION_TIMEOUT = 60.0
DEFAULT_SWEEP_INTERVAL = 5.0
DEFAULT_POLL_BUFFER_BYTES = 256 << 10
DEFAULT_MAX_SEND_BYTES = 1 << 20
DEFAULT_HEARTBEAT_INTERVAL = 10.0
DEFAULT_STREAM_MAX_DURATION = 45.0
DEFAULT_COALESCE_WINDOW = 0.002
STREAM_READ_GRACE = 10.0
MAX_CONNECT_BODY = 64 << 10


class DisconnectReason(enum.Enum):
    CLIENT_DELETE = "client_delete"
    EVICTED = "evicted"
    SERVER_CLOSE = "server_close"
    PROTOCOL_VIOLATION = "protocol_violation"


class StatusError(Exception):
    """Raised by a hook to choose the HTTP status of the rejection."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


@dataclass
class ServerConfig:
    """Server limits, handed to clients at connect time (§7).

    poll_mode="stream" offers streamed download and streamed upload; the
    client still has to ask for each.
    """

    poll_mode: str = POLL_MODE_BATCH
    poll_timeout: float = DEFAULT_POLL_TIMEOUT
    session_timeout: float = DEFAULT_SESSION_TIMEOUT
    sweep_interval: float = DEFAULT_SWEEP_INTERVAL
    coalesce_window: float = DEFAULT_COALESCE_WINDOW
    poll_buffer_bytes: int = DEFAULT_POLL_BUFFER_BYTES
    max_send_bytes: int = DEFAULT_MAX_SEND_BYTES
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL
    stream_max_duration: float = DEFAULT_STREAM_MAX_DURATION

    def check(self) -> None:
        if self.poll_mode not in (POLL_MODE_BATCH, POLL_MODE_STREAM):
            raise ValueError(f"poll_mode {self.poll_mode!r}: only batch and stream are implemented")
        if self.session_timeout < 2 * self.poll_timeout:
            raise ValueError(
                f"session_timeout={self.session_timeout} is below 2×poll_timeout={self.poll_timeout}; "
                "a healthy client between polls would be swept as dead"
            )
        if self.poll_mode == POLL_MODE_STREAM and self.stream_max_duration < 2 * self.heartbeat_interval:
            raise ValueError(
                f"stream_max_duration={self.stream_max_duration} is below "
                f"2×heartbeat_interval={self.heartbeat_interval}"
            )
        for name in ("poll_timeout", "sweep_interval", "coalesce_window", "heartbeat_interval"):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.poll_buffer_bytes <= 0 or self.max_send_bytes <= 0:
            raise ValueError("poll_buffer_bytes and max_send_bytes must be positive")

    def limits(self, streamed: bool) -> dict[str, int]:
        lim = {
            "max_send_bytes": self.max_send_bytes,
            "poll_timeout_ms": _ms(self.poll_timeout),
            "session_timeout_ms": _ms(self.session_timeout),
            "poll_buffer_bytes": self.poll_buffer_bytes,
        }
        if streamed:
            lim["heartbeat_interval_ms"] = _ms(self.heartbeat_interval)
            lim["stream_max_duration_ms"] = _ms(self.stream_max_duration)
        return lim


def _ms(seconds: float) -> int:
    return int(seconds * 1000)


Authenticate = Callable[[web.Request, dict[str, Any]], Awaitable["dict[str, str] | None"]]
OnConnect = Callable[["ServerSession", dict[str, str]], Awaitable[None]]


@dataclass
class Hooks:
    """Application callbacks; every one is optional.

    authenticate vets a connect: raising StatusError rejects it with that
    status, any other exception with 401. The meta it returns is merged over
    the client's, and wins.

    on_connect runs after the session is registered, before the response is
    written, so a first poll racing it still finds the session. Raising
    aborts the connect with 500.

    on_poll runs on every poll before any wait, and must not block.

    on_disconnect runs once when the server ends a session (DELETE, eviction,
    close_session); not when the application closes it through
    ServerSession.close().
    """

    authenticate: Authenticate | None = None
    on_connect: OnConnect | None = None
    on_poll: Callable[["ServerSession", web.Request], None] | None = None
    on_disconnect: Callable[["ServerSession", DisconnectReason], None] | None = None


class _Pipe:
    """An unbounded byte queue with BufferedPipe.ReadAvailable's semantics."""

    def __init__(self) -> None:
        self._buf = bytearray()
        self.closed = False
        self._waiters: list[asyncio.Future] = []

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

    def write(self, data: bytes) -> None:
        if self.closed:
            raise BrokenPipeError("pollmux: session closed")
        if data:
            self._buf += data
            self._wake()

    def close(self) -> None:
        self.closed = True
        self._wake()

    def __len__(self) -> int:
        return len(self._buf)

    def _take(self, n: int) -> bytes:
        data = bytes(self._buf[:n])
        del self._buf[:n]
        return data

    async def read(self, n: int) -> bytes:
        while not self._buf:
            if self.closed:
                return b""
            await self._wait(None)
        return self._take(n)

    async def read_available(self, n: int, timeout: float, coalesce: float) -> bytes | None:
        """Up to n bytes: None once closed and drained, b"" after timeout.

        Waits up to timeout for the first byte, then up to coalesce for more
        unless n bytes are already there.
        """
        loop = asyncio.get_running_loop()
        if not self._buf:
            deadline = loop.time() + timeout
            while not self._buf and not self.closed:
                left = deadline - loop.time()
                if left <= 0:
                    return b""
                await self._wait(left)
            if not self._buf:
                return None
        deadline = loop.time() + coalesce
        while len(self._buf) < n and not self.closed:
            left = deadline - loop.time()
            if left <= 0:
                break
            await self._wait(left)
        return self._take(n)


class ServerSession:
    """One pollmux session seen from the application: an ordered byte stream.

    read() returns b"" once the session has ended; write() raises
    BrokenPipeError after it has. It satisfies the yamux Transport protocol.
    """

    def __init__(self, session_id: str, meta: dict[str, str], poll_mode: str, upload_stream: bool) -> None:
        self.id = session_id
        self.meta = meta
        self.poll_mode = poll_mode
        self.upload_stream = upload_stream
        self._up = _Pipe()
        self._down = _Pipe()
        self._closed = False
        self._closed_event = asyncio.Event()
        self.poll_in_flight = 0
        self.last_active = asyncio.get_running_loop().time()

    async def read(self, n: int = 65536) -> bytes:
        return await self._up.read(n)

    async def write(self, data: bytes) -> int:
        self._down.write(data)
        return len(data)

    async def close(self) -> None:
        self._mark_closed()

    @property
    def closed(self) -> bool:
        return self._closed

    async def wait_closed(self) -> None:
        await self._closed_event.wait()

    def _mark_closed(self) -> bool:
        if self._closed:
            return False
        self._closed = True
        self._up.close()
        self._down.close()
        self._closed_event.set()
        return True

    def _touch(self) -> None:
        self.last_active = asyncio.get_running_loop().time()


class _TooLarge(Exception):
    pass


async def _read_bounded(request: web.Request, limit: int) -> bytes:
    buf = bytearray()
    while True:
        chunk = await request.content.readany()
        if not chunk:
            return bytes(buf)
        buf += chunk
        if len(buf) > limit:
            raise _TooLarge


def _error(status: int, message: str) -> web.Response:
    return web.json_response({"error": message}, status=status)


_BOOL_FIELDS = ("prefer_stream_mode", "prefer_stream_upload", "prefer_websocket", "prefer_resume", "batch_resume")
_INT_FIELDS = ("protocol_version", "poll_interval_ms")


def parse_connect_request(body: bytes) -> dict[str, Any]:
    """Decode a connect body as the reference does: an empty body is an empty
    request, unknown fields are ignored, known fields must have their types.
    Raises ProtocolError for a malformed body (400)."""
    text = body.decode("utf-8", errors="strict").strip() if body else ""
    if not text:
        return {}
    try:
        obj, _ = json.JSONDecoder().raw_decode(text)
    except ValueError as e:
        raise ProtocolError(f"malformed connect request: {e}") from None
    if obj is None:
        return {}
    if not isinstance(obj, dict):
        raise ProtocolError("malformed connect request: not a JSON object")
    req: dict[str, Any] = {}
    for k in _BOOL_FIELDS:
        v = obj.get(k)
        if v is not None and not isinstance(v, bool):
            raise ProtocolError(f"malformed connect request: {k} is not a boolean")
        req[k] = bool(v)
    for k in _INT_FIELDS:
        v = obj.get(k)
        if v is not None and (isinstance(v, bool) or not isinstance(v, int)):
            raise ProtocolError(f"malformed connect request: {k} is not an integer")
        req[k] = v or 0
    meta = obj.get("meta")
    if meta is not None:
        if not isinstance(meta, dict) or not all(isinstance(v, str) for v in meta.values()):
            raise ProtocolError("malformed connect request: meta is not an object of strings")
    req["meta"] = dict(meta or {})
    return req


class Server:
    """The pollmux endpoints and the session store behind them.

    Mount it with add_routes(app); start() and stop() run the sweeper (or use
    add_routes' on_startup/on_cleanup wiring).
    """

    def __init__(self, config: ServerConfig | None = None, hooks: Hooks | None = None) -> None:
        self.config = config or ServerConfig()
        self.config.check()
        self.hooks = hooks or Hooks()
        self._sessions: dict[str, ServerSession] = {}
        self._sweeper: asyncio.Task | None = None

    # ---- wiring ----

    def add_routes(self, app: web.Application, prefix: str = "/tunnel") -> None:
        prefix = "/" + prefix.strip("/") if prefix.strip("/") else ""
        app.router.add_post(prefix + "/connect", self.connect_handler)
        app.router.add_post(prefix + "/{id}/poll", self.poll_handler)
        app.router.add_delete(prefix + "/{id}", self.delete_handler)

        async def on_startup(_app: web.Application) -> None:
            self.start()

        async def on_cleanup(_app: web.Application) -> None:
            await self.stop()

        app.on_startup.append(on_startup)
        app.on_cleanup.append(on_cleanup)

    def start(self) -> None:
        if self._sweeper is None:
            self._sweeper = asyncio.create_task(self._sweep_loop(), name="pollmux-sweeper")

    async def stop(self) -> None:
        """Stop the sweeper and close every session (reason SERVER_CLOSE)."""
        if self._sweeper is not None:
            self._sweeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper
            self._sweeper = None
        for s in list(self._sessions.values()):
            self.close_session(s, DisconnectReason.SERVER_CLOSE)

    # ---- store ----

    def get(self, session_id: str) -> ServerSession | None:
        return self._sessions.get(session_id)

    def sessions(self) -> list[ServerSession]:
        return list(self._sessions.values())

    def close_session(self, s: ServerSession, reason: DisconnectReason) -> bool:
        """Remove and close s; report reason to on_disconnect. Returns whether
        this call ended it."""
        if self._sessions.get(s.id) is not s:
            return False
        del self._sessions[s.id]
        if not s._mark_closed():
            return False
        self._disconnected(s, reason)
        return True

    def close_if_idle(self, s: ServerSession, reason: DisconnectReason) -> bool:
        """close_session, but only while no poll is attached."""
        if s.poll_in_flight:
            return False
        return self.close_session(s, reason)

    def _disconnected(self, s: ServerSession, reason: DisconnectReason) -> None:
        if self.hooks.on_disconnect is not None:
            try:
                self.hooks.on_disconnect(s, reason)
            except Exception:
                log.exception("pollmux: on_disconnect failed")

    def sweep(self) -> None:
        """Evict sessions with nothing attached and no request for
        session_timeout (§15.2). Sessions the application closed are
        forgotten the same way, silently."""
        now = asyncio.get_running_loop().time()
        for s in list(self._sessions.values()):
            if s.poll_in_flight or now - s.last_active <= self.config.session_timeout:
                continue
            del self._sessions[s.id]
            if s._mark_closed():
                log.info("pollmux: evicting idle session %s", s.id)
                self._disconnected(s, DisconnectReason.EVICTED)

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.sweep_interval)
            self.sweep()

    # ---- handlers ----

    async def connect_handler(self, request: web.Request) -> web.StreamResponse:
        try:
            body = await _read_bounded(request, MAX_CONNECT_BODY)
            req = parse_connect_request(body)
        except (_TooLarge, UnicodeDecodeError, ProtocolError) as e:
            return _error(400, str(e) or "malformed connect request")
        version = req.get("protocol_version", 0)
        if version != PROTOCOL_VERSION:
            return _error(426, f"unsupported protocol_version {version}, this server speaks {PROTOCOL_VERSION}")

        meta: dict[str, str] = req["meta"]
        if self.hooks.authenticate is not None:
            try:
                auth_meta = await self.hooks.authenticate(request, req)
            except StatusError as e:
                return _error(e.status, str(e))
            except Exception as e:
                return _error(401, str(e) or "unauthorized")
            meta.update(auth_meta or {})

        cfg = self.config
        offers_stream = cfg.poll_mode == POLL_MODE_STREAM
        stream_down = offers_stream and req["prefer_stream_mode"]
        stream_up = offers_stream and req["prefer_stream_upload"]
        poll_mode = POLL_MODE_STREAM if stream_down else POLL_MODE_BATCH

        sid = secrets.token_hex(16)
        s = ServerSession(sid, meta, poll_mode, stream_up)
        self._sessions[sid] = s
        if self.hooks.on_connect is not None:
            try:
                await self.hooks.on_connect(s, meta)
            except Exception:
                log.exception("pollmux: on_connect rejected session %s", sid)
                if self._sessions.get(sid) is s:
                    del self._sessions[sid]
                s._mark_closed()
                return _error(500, "failed to set up session")
        log.info("pollmux: session created %s", sid)

        resp: dict[str, Any] = {
            "protocol_version": PROTOCOL_VERSION,
            "session_id": sid,
            "limits": cfg.limits(stream_down or stream_up),
        }
        if meta:
            resp["meta"] = meta
        resp["poll_mode"] = poll_mode
        if stream_up:
            resp["upload_stream_mode"] = POLL_MODE_STREAM
        return web.json_response(resp)

    async def poll_handler(self, request: web.Request) -> web.StreamResponse:
        s = self._sessions.get(request.match_info["id"])
        if s is None:
            return _error(404, "session not found")
        if s.closed:
            return _error(410, "session closed")
        s.poll_in_flight += 1
        try:
            s._touch()
            if self.hooks.on_poll is not None:
                self.hooks.on_poll(s, request)
            if request.headers.get(HEADER_SEND_STREAM) == "true":
                return await self._send_stream(request, s)
            try:
                data = await _read_bounded(request, self.config.max_send_bytes)
            except _TooLarge:
                log.error(
                    "pollmux: closing session %s: request body exceeded max_send_bytes=%d",
                    s.id,
                    self.config.max_send_bytes,
                )
                self.close_session(s, DisconnectReason.PROTOCOL_VIOLATION)
                return _error(413, f"request body exceeds max_send_bytes={self.config.max_send_bytes}")
            with contextlib.suppress(BrokenPipeError):
                s._up.write(data)
            if request.headers.get(HEADER_SEND_ONLY) == "true":
                return web.Response(status=200)
            if s.poll_mode == POLL_MODE_STREAM:
                return await self._stream_poll(request, s)
            got = await s._down.read_available(
                self.config.poll_buffer_bytes, self.config.poll_timeout, self.config.coalesce_window
            )
            if got:
                return web.Response(status=200, body=got, content_type="application/octet-stream")
            if got is None:
                return _error(410, "session closed")
            return web.Response(status=204)
        finally:
            s.poll_in_flight -= 1
            s._touch()

    async def _stream_poll(self, request: web.Request, s: ServerSession) -> web.StreamResponse:
        cfg = self.config
        resp = web.StreamResponse(
            status=200, headers={"Content-Type": "application/octet-stream", "X-Accel-Buffering": "no"}
        )
        await resp.prepare(request)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + cfg.stream_max_duration
        try:
            while True:
                got = await s._down.read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window)
                if got is None:
                    await resp.write(encode_frame(Frame(FRAME_GONE)))
                    break
                await resp.write(encode_frame(Frame(FRAME_DATA, got) if got else Frame(FRAME_HEARTBEAT)))
                if loop.time() > deadline:
                    await resp.write(encode_frame(Frame(FRAME_END)))
                    break
            await resp.write_eof()
        except (ConnectionError, RuntimeError) as e:
            log.debug("pollmux: stream poll for %s ended: %s", s.id, e)
        return resp

    async def _send_stream(self, request: web.Request, s: ServerSession) -> web.StreamResponse:
        probe = request.headers.get(HEADER_SEND_STREAM_PROBE) == "true"
        dec = FrameDecoder(self.config.max_send_bytes)
        idle = self.config.heartbeat_interval + STREAM_READ_GRACE
        while True:
            try:
                chunk = await asyncio.wait_for(request.content.readany(), idle)
            except asyncio.TimeoutError:
                log.debug("pollmux: send stream for %s went idle", s.id)
                return _error(408, "send stream idle")
            if not chunk:
                if dec.at_boundary:
                    return web.Response(status=200)
                return _error(400, "send stream ended mid-frame")
            try:
                frames = list(dec.feed(chunk))
            except ProtocolError as e:
                return _error(400, f"undecodable frame: {e}")
            for f in frames:
                if f.type == FRAME_DATA:
                    if not f.data or probe:
                        continue
                    try:
                        s._up.write(f.data)
                    except BrokenPipeError:
                        return _error(410, "session closed")
                elif f.type == FRAME_HEARTBEAT:
                    continue
                elif f.type == FRAME_END:
                    return web.Response(status=200)
                else:
                    return _error(400, f"unexpected frame type {f.type:#x} on send-stream")

    async def delete_handler(self, request: web.Request) -> web.StreamResponse:
        s = self._sessions.get(request.match_info["id"])
        if s is None:
            return _error(404, "session not found")
        if not self.close_session(s, DisconnectReason.CLIENT_DELETE):
            self._sessions.pop(s.id, None)
        log.info("pollmux: session deleted %s", s.id)
        return web.Response(status=200)


__all__ = [
    "DisconnectReason",
    "Hooks",
    "Server",
    "ServerConfig",
    "ServerSession",
    "StatusError",
    "parse_connect_request",
]
