"""pollmux server on aiohttp (conformance levels L0–L4).

Serves batch polls (§9), streamed download (§11) and streamed upload with its
probe (§12) — one switch, poll_mode="stream", offers both streamed
directions, as the reference does — WebSocket attachment (§13) with
enable_websocket and resumable sessions (§14) with enable_resume.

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
from typing import Any, Awaitable, Callable, Coroutine

from aiohttp import WSMsgType, web

from ._compat import wait_for
from .pipe import Pipe
from .protocol import (
    FRAME_ACK,
    FRAME_DATA,
    FRAME_END,
    FRAME_GONE,
    FRAME_HEARTBEAT,
    FRAME_SEQ_DATA,
    HEADER_RECEIVE_ONLY,
    HEADER_RECV_OFFSET,
    HEADER_SEND_OFFSET,
    HEADER_SEND_ONLY,
    HEADER_SEND_STREAM,
    HEADER_SEND_STREAM_PROBE,
    OFFSET_LEN,
    POLL_MODE_BATCH,
    POLL_MODE_STREAM,
    PROTOCOL_VERSION,
    TRANSPORT_WEBSOCKET,
    Frame,
    FrameDecoder,
    ProtocolError,
    decode_ws_message,
    encode_frame,
    encode_ws_message,
    parse_offset_header,
)
from .reliable import DEFAULT_MAX_REPLAY_BYTES, Attachment, NextKind, RelError, Reliable

log = logging.getLogger("pollmux.server")

DEFAULT_POLL_TIMEOUT = 30.0
DEFAULT_SESSION_TIMEOUT = 60.0
DEFAULT_SWEEP_INTERVAL = 5.0
DEFAULT_POLL_BUFFER_BYTES = 256 << 10
DEFAULT_MAX_SEND_BYTES = 1 << 20
DEFAULT_HEARTBEAT_INTERVAL = 10.0
DEFAULT_STREAM_MAX_DURATION = 45.0
DEFAULT_COALESCE_WINDOW = 0.002
DEFAULT_RESUME_GRACE = 30.0
MAX_RESUME_GRACE = 300.0
DEFAULT_MAX_DETACHED_RESUMABLE = 1024
STREAM_READ_GRACE = 10.0
# Slack on a resumable pure-batch session's announced poll interval before
# the sweeper counts it as detached.
BATCH_POLL_GAP_ALLOWANCE = 10.0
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
    client still has to ask for each. enable_websocket and enable_resume
    offer WebSocket attachment and resumable sessions to clients that ask.
    max_replay_bytes (0: 16 MiB) bounds what each direction of a resumable
    session retains; past it the session stops being resumable.
    max_detached_resumable caps resumable sessions waiting detached at once
    (0: no cap). high_water_warn logs one warning when either direction of
    a session buffers that many bytes (0: off).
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
    enable_websocket: bool = False
    enable_resume: bool = False
    resume_grace: float = DEFAULT_RESUME_GRACE
    max_replay_bytes: int = DEFAULT_MAX_REPLAY_BYTES
    max_detached_resumable: int = DEFAULT_MAX_DETACHED_RESUMABLE
    high_water_warn: int = 0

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
        if self.resume_grace > MAX_RESUME_GRACE:
            raise ValueError(f"resume_grace={self.resume_grace} exceeds {MAX_RESUME_GRACE}")
        if self.enable_resume and self.resume_grace <= 0:
            raise ValueError("resume_grace must be positive when resume is enabled")

    def limits(self, streamed: bool, resumable: bool = False) -> dict[str, int]:
        lim = {
            "max_send_bytes": self.max_send_bytes,
            "poll_timeout_ms": _ms(self.poll_timeout),
            "session_timeout_ms": _ms(self.session_timeout),
            "poll_buffer_bytes": self.poll_buffer_bytes,
        }
        if streamed:
            lim["heartbeat_interval_ms"] = _ms(self.heartbeat_interval)
            lim["stream_max_duration_ms"] = _ms(self.stream_max_duration)
        if resumable:
            lim["resume_grace_ms"] = _ms(self.resume_grace)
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

    on_poll_dropped runs when a poll ends without its response having been
    delivered: the client or a proxy dropped the connection.

    on_disconnect runs once when the server ends a session (DELETE, eviction,
    close_session); not when the application closes it through
    ServerSession.close().
    """

    authenticate: Authenticate | None = None
    on_connect: OnConnect | None = None
    on_poll: Callable[["ServerSession", web.Request], None] | None = None
    on_poll_dropped: Callable[["ServerSession"], None] | None = None
    on_disconnect: Callable[["ServerSession", DisconnectReason], None] | None = None


_DOWN, _UP, _BOTH = "down", "up", "both"


class _Attachments:
    """Which handler owns each direction of a resumable session (§14.6). A
    newcomer displaces the current owner."""

    def __init__(self, rs: Reliable | None) -> None:
        self._rs = rs
        self.down: Attachment | None = None
        self.up: Attachment | None = None
        self.resuming = False

    def _kick(self, a: Attachment | None, down: bool) -> None:
        if a is None:
            return
        a.kick()
        if down and self._rs is not None:
            self._rs.out.interrupt()

    def attach(self, direction: str) -> Attachment | None:
        """None while a resume handshake is in progress (503)."""
        if self.resuming:
            return None
        a = Attachment()
        if direction != _UP:
            old, self.down = self.down, a
            self._kick(old, True)
        if direction != _DOWN:
            old, self.up = self.up, a
            if old is not None and not old.kicked:
                self._kick(old, False)
        return a

    def detach(self, a: Attachment | None) -> None:
        if a is None:
            return
        if self.down is a:
            self.down = None
        if self.up is a:
            self.up = None

    def begin_resume(self) -> bool:
        if self.resuming:
            return False
        self.resuming = True
        down, up = self.down, self.up
        self.down = self.up = None
        self._kick(down, True)
        if up is not down:
            self._kick(up, False)
        return True

    def end_resume(self) -> None:
        self.resuming = False


class ServerSession:
    """One pollmux session seen from the application: an ordered byte stream.

    read() returns b"" once the session has ended; write() raises
    BrokenPipeError after it has. It satisfies the yamux Transport protocol.
    """

    def __init__(
        self,
        session_id: str,
        meta: dict[str, str],
        poll_mode: str,
        upload_stream: bool,
        *,
        websocket: bool = False,
        rs_config: ServerConfig | None = None,
        batch_resume: bool = False,
        poll_gap: float = 0.0,
    ) -> None:
        self.id = session_id
        self.meta = meta
        self.poll_mode = poll_mode
        self.upload_stream = upload_stream
        self.websocket = websocket
        self.batch_resume = batch_resume
        self._up = Pipe()
        self._down = Pipe()
        self.rs: Reliable | None = None
        self.resume_grace = 0.0
        if rs_config is not None:
            self.rs = Reliable(self._down, self._up, max_replay=rs_config.max_replay_bytes)
            self.resume_grace = rs_config.resume_grace
        self._att = _Attachments(self.rs)
        self.poll_gap = poll_gap
        self._closed = False
        self.closed_at: float | None = None
        self._closed_event = asyncio.Event()
        self.poll_in_flight = 0
        now = asyncio.get_running_loop().time()
        self.last_active = now
        # When the last transport left; a resumable session's grace runs from here.
        self.detached_at = now
        self.ws_attached = False

    @property
    def stream_download(self) -> bool:
        return self.poll_mode == POLL_MODE_STREAM

    @property
    def stream_upload(self) -> bool:
        return self.upload_stream

    @property
    def resumable(self) -> bool:
        """Whether the session negotiated resume and can still be resumed."""
        return self.rs is not None and not self.rs.broken

    @property
    def resume_deadline(self) -> float | None:
        """When (event loop time) a detached resumable session's grace runs
        out; None unless the session is resumable and has nothing attached."""
        if not self.resumable or self.poll_in_flight or self._closed:
            return None
        return self.detached_at + self.resume_grace

    @property
    def hi_water(self) -> tuple[int, int]:
        """The most bytes each direction ever buffered: (to server, to client)."""
        return self._up.hi_water, self._down.hi_water

    def _in_resume_grace(self, now: float) -> bool:
        return self.resumable and not self.poll_in_flight and now - self.detached_at <= self.resume_grace

    def _resume_expired(self, now: float) -> bool:
        return self.resumable and not self.poll_in_flight and now - self.detached_at > self.resume_grace

    async def read(self, n: int = 65536) -> bytes:
        return await self._up.read(n)

    async def write(self, data: bytes) -> int:
        if not self._down.write(data):
            raise BrokenPipeError("pollmux: session closed")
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
        self.closed_at = asyncio.get_running_loop().time()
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


async def _race(*coros: Coroutine[Any, Any, Any]) -> Any:
    """Run coros until the first ends; cancel the rest; its outcome is ours."""
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return next(t for t in tasks if t in done).result()


_KICKED = object()


async def _until_kicked(att: Attachment) -> object:
    await att.wait_kicked()
    return _KICKED


_BOOL_FIELDS = ("prefer_stream_mode", "prefer_stream_upload", "prefer_websocket", "prefer_resume", "batch_resume")
_INT_FIELDS = ("protocol_version", "poll_interval_ms")


def _first_object(body: bytes, what: str) -> dict[str, Any] | None:
    text = body.decode("utf-8", errors="strict").strip() if body else ""
    if not text:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(text)
    except ValueError as e:
        raise ProtocolError(f"malformed {what}: {e}") from None
    if obj is None:
        return None
    if not isinstance(obj, dict):
        raise ProtocolError(f"malformed {what}: not a JSON object")
    return obj


def parse_connect_request(body: bytes) -> dict[str, Any]:
    """Decode a connect body as the reference does: an empty body is an empty
    request, unknown fields are ignored, known fields must have their types.
    Raises ProtocolError for a malformed body (400)."""
    obj = _first_object(body, "connect request") or {}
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


def parse_resume_request(body: bytes) -> tuple[int, int]:
    """A resume request body (§14.5): (protocol_version, recv_offset)."""
    obj = _first_object(body, "resume request") or {}
    version = obj.get("protocol_version")
    if version is not None and (isinstance(version, bool) or not isinstance(version, int)):
        raise ProtocolError("malformed resume request: protocol_version is not an integer")
    offset = obj.get("recv_offset")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or not 0 <= offset < 1 << 64):
        raise ProtocolError("malformed resume request: recv_offset is not an unsigned integer")
    return version or 0, offset or 0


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
        app.router.add_get(prefix + "/{id}/ws", self.websocket_handler)
        app.router.add_post(prefix + "/{id}/resume", self.resume_handler)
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

    def _remove_and_close(self, s: ServerSession, require_idle: bool) -> bool:
        if self._sessions.get(s.id) is not s or s.closed:
            return False
        if require_idle and (s.poll_in_flight or s._in_resume_grace(asyncio.get_running_loop().time())):
            return False
        del self._sessions[s.id]
        return s._mark_closed()

    def close_session(self, s: ServerSession, reason: DisconnectReason) -> bool:
        """Remove and close s; report reason to on_disconnect. Returns whether
        this call ended it."""
        if not self._remove_and_close(s, False):
            return False
        self._disconnected(s, reason)
        return True

    def close_if_idle(self, s: ServerSession, reason: DisconnectReason) -> bool:
        """close_session, but only while nothing is attached and the session
        is not a detached resumable one still inside its grace."""
        if not self._remove_and_close(s, True):
            return False
        self._disconnected(s, reason)
        return True

    def _disconnected(self, s: ServerSession, reason: DisconnectReason) -> None:
        if self.hooks.on_disconnect is not None:
            try:
                self.hooks.on_disconnect(s, reason)
            except Exception:
                log.exception("pollmux: on_disconnect failed")

    def sweep(self) -> None:
        """Evict sessions with nothing attached and no request for
        session_timeout — or, for a resumable one, detached for longer than
        its grace — and the longest-detached resumable sessions beyond
        max_detached_resumable (§15.3). Sessions the application closed are
        forgotten silently session_timeout after closing."""
        now = asyncio.get_running_loop().time()
        timeout = self.config.session_timeout
        expired: list[ServerSession] = []
        detached: list[ServerSession] = []
        for s in list(self._sessions.values()):
            if s.closed:
                if s.closed_at is not None and now - s.closed_at > timeout:
                    del self._sessions[s.id]
                continue
            if s.poll_in_flight:
                continue
            if s.resumable:
                away = now - s.detached_at
                if away <= s.resume_grace:
                    if away > s.poll_gap:
                        detached.append(s)
                    continue
            elif now - s.last_active <= timeout:
                continue
            expired.append(s)
        cap = self.config.max_detached_resumable
        if cap > 0 and len(detached) > cap:
            detached.sort(key=lambda s: s.detached_at)
            expired.extend(detached[: len(detached) - cap])
        for s in expired:
            if self._sessions.get(s.id) is s:
                del self._sessions[s.id]
            if s._mark_closed():
                log.info("pollmux: evicting idle session %s", s.id)
                self._disconnected(s, DisconnectReason.EVICTED)

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.sweep_interval)
            self.sweep()

    def _begin_poll(self, s: ServerSession) -> bool:
        now = asyncio.get_running_loop().time()
        if s.closed or s._resume_expired(now):
            return False
        s.poll_in_flight += 1
        s.last_active = now
        return True

    def _end_poll(self, s: ServerSession, delivered: bool, websocket: bool = False) -> None:
        s.poll_in_flight -= 1
        s._touch()
        if websocket:
            s.ws_attached = False
        if not s.poll_in_flight:
            s.detached_at = s.last_active
        if not delivered and self.hooks.on_poll_dropped is not None:
            try:
                self.hooks.on_poll_dropped(s)
            except Exception:
                log.exception("pollmux: on_poll_dropped failed")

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
        websocket = cfg.enable_websocket and req["prefer_websocket"]
        # §6: WebSocket, both directions streamed, or the batch capability.
        resumable = (
            cfg.enable_resume
            and req["prefer_resume"]
            and (websocket or req["batch_resume"] or (stream_down and stream_up))
        )
        batch_resume = resumable and req["batch_resume"]
        poll_gap = 0.0
        if resumable and not websocket and not stream_up and not stream_down:
            ms = min(max(req["poll_interval_ms"], 0), _ms(cfg.resume_grace))
            poll_gap = ms / 1000 + BATCH_POLL_GAP_ALLOWANCE

        sid = secrets.token_hex(16)
        s = ServerSession(
            sid,
            meta,
            POLL_MODE_STREAM if stream_down else POLL_MODE_BATCH,
            stream_up,
            websocket=websocket,
            rs_config=cfg if resumable else None,
            batch_resume=batch_resume,
            poll_gap=poll_gap,
        )
        if s.rs is not None and not websocket and not stream_up:
            # Every upload response carries the upstream ack.
            s.rs.disable_eager_ack()
        if cfg.high_water_warn > 0:
            s._up.watch_high_water(cfg.high_water_warn, f"session {sid} to_server")
            s._down.watch_high_water(cfg.high_water_warn, f"session {sid} to_client")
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
        log.info("pollmux: session created %s (resumable: %s)", sid, "true" if resumable else "false")

        resp: dict[str, Any] = {
            "protocol_version": PROTOCOL_VERSION,
            "session_id": sid,
            "limits": cfg.limits(stream_down or stream_up or websocket, resumable),
        }
        if meta:
            resp["meta"] = meta
        resp["poll_mode"] = s.poll_mode
        if stream_up:
            resp["upload_stream_mode"] = POLL_MODE_STREAM
        if websocket:
            resp["transport"] = TRANSPORT_WEBSOCKET
        if resumable:
            resp["resumable"] = True
        if batch_resume:
            resp["batch_resume"] = True
        return web.json_response(resp)

    async def poll_handler(self, request: web.Request) -> web.StreamResponse:
        s = self._sessions.get(request.match_info["id"])
        if s is None:
            return _error(404, "session not found")
        if not self._begin_poll(s):
            return _error(410, "session closed")
        delivered = False
        try:
            if self.hooks.on_poll is not None:
                self.hooks.on_poll(s, request)
            resp, delivered = await self._poll(request, s)
            return resp
        finally:
            self._end_poll(s, delivered)

    async def _poll(self, request: web.Request, s: ServerSession) -> tuple[web.StreamResponse, bool]:
        cfg = self.config
        headers = request.headers
        if headers.get(HEADER_SEND_STREAM) == "true":
            if s.rs is not None and (s.websocket or not s.stream_upload):
                return _error(400, "session did not negotiate streamed uploads"), True
            return await self._send_stream(request, s), True
        if s.rs is not None:
            send = headers.get(HEADER_SEND_ONLY) == "true"
            receive = headers.get(HEADER_RECEIVE_ONLY) == "true"
            if s.websocket or send == receive:
                return _error(400, "resumable HTTP session requires exactly one direction"), True
            if receive and s.stream_download:
                return await self._stream_poll(request, s)
            if s.batch_resume and (not send or not s.stream_upload):
                return await self._batch_resumable(request, s, send), True
            return _error(400, "session did not negotiate this batch direction"), True
        try:
            data = await _read_bounded(request, cfg.max_send_bytes)
        except _TooLarge:
            log.error(
                "pollmux: closing session %s: request body exceeded max_send_bytes=%d", s.id, cfg.max_send_bytes
            )
            self.close_session(s, DisconnectReason.PROTOCOL_VIOLATION)
            return _error(413, f"request body exceeds max_send_bytes={cfg.max_send_bytes}"), True
        s._up.write(data)
        if headers.get(HEADER_SEND_ONLY) == "true":
            return web.Response(status=200), True
        if s.stream_download:
            return await self._stream_poll(request, s)
        got = await s._down.read_available(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window)
        if got:
            return web.Response(status=200, body=got, content_type="application/octet-stream"), True
        if got is None:
            return _error(410, "session closed"), True
        return web.Response(status=204), True

    async def _next_stream_chunk(self, s: ServerSession, att: Attachment | None) -> tuple[bytes, bool] | None:
        """The next piece of a streamed download and whether it ends the
        stream; None once a newer transport displaced this one."""
        cfg = self.config
        rs = s.rs
        if rs is None or att is None:
            got = await s._down.read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window)
            if got is None:
                return encode_frame(Frame(FRAME_GONE)), True
            return encode_frame(Frame(FRAME_DATA, got) if got else Frame(FRAME_HEARTBEAT)), False
        while True:
            nx = await rs.next_out(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window, att)
            if nx.kind is NextKind.CLOSED:
                return encode_frame(Frame(FRAME_GONE)), True
            if nx.kind is NextKind.KICKED:
                return None
            out = bytearray()
            ack = rs.take_ack()
            if ack is not None:
                out += encode_frame(Frame(FRAME_ACK, offset=ack))
            if nx.kind is NextKind.DATA:
                out += encode_frame(Frame(FRAME_SEQ_DATA, nx.data, nx.offset))
            elif nx.kind is not NextKind.INTERRUPTED:
                out += encode_frame(Frame(FRAME_HEARTBEAT))
            if out:
                return bytes(out), False

    async def _stream_poll(self, request: web.Request, s: ServerSession) -> tuple[web.StreamResponse, bool]:
        cfg = self.config
        att = None
        if s.rs is not None:
            att = s._att.attach(_DOWN)
            if att is None:
                return _error(503, "a resume is in progress, retry"), True
            s.rs.reset_ack()
        try:
            resp = web.StreamResponse(
                status=200, headers={"Content-Type": "application/octet-stream", "X-Accel-Buffering": "no"}
            )
            await resp.prepare(request)
            loop = asyncio.get_running_loop()
            deadline = loop.time() + cfg.stream_max_duration
            try:
                while True:
                    got = await self._next_stream_chunk(s, att)
                    if got is None:
                        break
                    chunk, ended = got
                    if not ended and loop.time() > deadline:
                        chunk += encode_frame(Frame(FRAME_END))
                        ended = True
                    await resp.write(chunk)
                    if ended:
                        break
                await resp.write_eof()
            except (ConnectionError, RuntimeError) as e:
                log.debug("pollmux: stream poll for %s ended: %s", s.id, e)
                return resp, False
            return resp, True
        finally:
            s._att.detach(att)

    async def _send_stream(self, request: web.Request, s: ServerSession) -> web.StreamResponse:
        probe = request.headers.get(HEADER_SEND_STREAM_PROBE) == "true"
        rs = None if probe else s.rs
        if rs is None:
            return await self._send_stream_body(request, s, None, probe)
        att = s._att.attach(_UP)
        if att is None:
            return _error(503, "a resume is in progress, retry")
        try:
            r = await _race(self._send_stream_body(request, s, att, probe), _until_kicked(att))
            return _error(503, "displaced by a newer transport") if r is _KICKED else r
        finally:
            s._att.detach(att)

    async def _send_stream_body(
        self, request: web.Request, s: ServerSession, att: Attachment | None, probe: bool
    ) -> web.StreamResponse:
        rs = None if probe else s.rs
        dec = FrameDecoder(self.config.max_send_bytes)
        idle = self.config.heartbeat_interval + STREAM_READ_GRACE
        while True:
            try:
                chunk = await wait_for(request.content.readany(), idle)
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
                    if rs is not None:
                        rs.mark_broken()
                        return _error(400, "resumable session requires seq-data frames")
                    if not s._up.write(f.data):
                        return _error(410, "session closed")
                elif f.type in (FRAME_SEQ_DATA, FRAME_ACK):
                    if rs is None or att is None:
                        return _error(400, "seq-data and ack frames require a resumable session")
                    if att.kicked:
                        return _error(503, "displaced by a newer transport")
                    try:
                        if f.type == FRAME_ACK:
                            rs.ack(f.offset or 0)
                        else:
                            rs.recv_in(f.offset or 0, f.data)
                    except RelError as e:
                        if e.kind == RelError.CLOSED:
                            return _error(410, "session closed")
                        log.warning("pollmux: send stream of %s rejected, no longer resumable: %s", s.id, e)
                        return _error(400, str(e))
                elif f.type == FRAME_HEARTBEAT:
                    continue
                elif f.type == FRAME_END:
                    return web.Response(status=200)
                else:
                    return _error(400, f"unexpected frame type {f.type:#x} on send-stream")

    async def _batch_resumable(self, request: web.Request, s: ServerSession, send: bool) -> web.StreamResponse:
        """A numbered batch request (§14.7): one direction, offsets in headers."""
        cfg = self.config
        rs = s.rs
        assert rs is not None
        try:
            ack = parse_offset_header(request.headers.getall(HEADER_RECV_OFFSET, []), HEADER_RECV_OFFSET)
            off = parse_offset_header(request.headers.getall(HEADER_SEND_OFFSET, []), HEADER_SEND_OFFSET) if send else 0
        except ProtocolError as e:
            return _error(400, str(e))
        if not send:
            try:
                await wait_for(_read_bounded(request, 0), STREAM_READ_GRACE)
            except (_TooLarge, asyncio.TimeoutError):
                return _error(400, "receive-only batch must have an empty body")
        att = s._att.attach(_UP if send else _DOWN)
        if att is None:
            return _error(503, "a resume is in progress, retry")
        try:
            data = b""
            if send:
                try:
                    r = await _race(_read_bounded(request, cfg.max_send_bytes), _until_kicked(att))
                except _TooLarge:
                    self.close_session(s, DisconnectReason.PROTOCOL_VIOLATION)
                    return _error(413, "batch body exceeds max_send_bytes")
                if r is _KICKED:
                    return _error(503, "displaced by a newer transport")
                data = r
            if att.kicked:
                return _error(503, "displaced by a newer transport")
            try:
                rs.ack(ack)
            except RelError as e:
                return _error(400, str(e))
            if send:
                try:
                    rs.recv_in(off, data)
                except RelError as e:
                    return _error(410 if e.kind == RelError.CLOSED else 400, str(e))
                return web.Response(status=200, headers={HEADER_RECV_OFFSET: str(rs.recv_offset)})
            # A batch client polls serially: anything past its ack went out
            # in a response it never got.
            rs.rewind_to_acked()
            nx = await rs.next_out(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window, att)
            recv = {HEADER_RECV_OFFSET: str(rs.recv_offset)}
            if nx.kind is NextKind.CLOSED:
                return _error(410, "session closed")
            if nx.kind is NextKind.KICKED:
                return _error(503, "displaced by a newer transport")
            if nx.kind is not NextKind.DATA:
                return web.Response(status=204, headers=recv)
            recv[HEADER_SEND_OFFSET] = str(nx.offset)
            return web.Response(status=200, body=nx.data, headers=recv, content_type="application/octet-stream")
        finally:
            s._att.detach(att)

    async def websocket_handler(self, request: web.Request) -> web.StreamResponse:
        """GET {prefix}/{id}/ws (§13)."""
        s = self._sessions.get(request.match_info["id"])
        if s is None:
            return _error(404, "session not found")
        if not s.websocket:
            return _error(400, "session was not negotiated for websocket transport")
        att = None
        if s.rs is not None:
            att = s._att.attach(_BOTH)
            if att is None:
                return _error(503, "a resume is in progress, retry")
        exclusive = att is None
        if s.closed or s._resume_expired(asyncio.get_running_loop().time()):
            s._att.detach(att)
            return _error(410, "session closed")
        if exclusive and s.ws_attached:
            return _error(409, "session already has a websocket attached")
        s.ws_attached = True
        s.poll_in_flight += 1
        s._touch()
        try:
            ws = web.WebSocketResponse(max_msg_size=self.config.max_send_bytes + 1 + OFFSET_LEN, compress=False)
            await ws.prepare(request)
            await self._run_websocket(ws, s, att)
            return ws
        finally:
            s._att.detach(att)
            self._end_poll(s, True, websocket=exclusive)

    async def _run_websocket(self, ws: web.WebSocketResponse, s: ServerSession, att: Attachment | None) -> None:
        cfg = self.config
        rs = s.rs if att is not None else None
        if rs is not None:
            if att.kicked:
                return
            rs.reset_ack()
        idle = cfg.heartbeat_interval + STREAM_READ_GRACE
        session_closed = object()

        async def read() -> str:
            while True:
                try:
                    msg = await ws.receive(timeout=idle)
                except asyncio.TimeoutError:
                    return f"no message for {idle}s"
                if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
                    return "peer closed"
                if msg.type != WSMsgType.BINARY:
                    continue
                try:
                    f = decode_ws_message(msg.data)
                except ProtocolError as e:
                    return str(e)
                if f.type == FRAME_HEARTBEAT:
                    continue
                if f.type == FRAME_DATA and s.rs is not None:
                    s.rs.mark_broken()
                    return "unnumbered data frame on a resumable session"
                if f.type == FRAME_DATA:
                    if f.data and not s._up.write(f.data):
                        return "session closed"
                elif f.type in (FRAME_SEQ_DATA, FRAME_ACK) and rs is not None and att is not None:
                    if att.kicked:
                        return "displaced"
                    try:
                        if f.type == FRAME_ACK:
                            rs.ack(f.offset or 0)
                        else:
                            rs.recv_in(f.offset or 0, f.data)
                    except RelError as e:
                        return str(e)
                else:
                    return f"unexpected websocket frame type {f.type:#x}"

        async def write() -> object:
            while True:
                msgs: list[bytes] = []
                if rs is not None and att is not None:
                    nx = await rs.next_out(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window, att)
                    if nx.kind is NextKind.CLOSED:
                        return session_closed
                    if nx.kind is NextKind.KICKED:
                        return "displaced"
                    ack = rs.take_ack()
                    if ack is not None:
                        msgs.append(encode_ws_message(Frame(FRAME_ACK, offset=ack)))
                    if nx.kind is NextKind.DATA:
                        msgs.append(encode_ws_message(Frame(FRAME_SEQ_DATA, nx.data, nx.offset)))
                    elif nx.kind is not NextKind.INTERRUPTED:
                        msgs.append(encode_ws_message(Frame(FRAME_HEARTBEAT)))
                else:
                    got = await s._down.read_available(
                        cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window
                    )
                    if got is None:
                        return session_closed
                    msgs.append(encode_ws_message(Frame(FRAME_DATA, got) if got else Frame(FRAME_HEARTBEAT)))
                for m in msgs:
                    try:
                        await wait_for(ws.send_bytes(m), idle)
                    except asyncio.TimeoutError:
                        return "write timed out"
                    except (ConnectionError, RuntimeError) as e:
                        return str(e) or "write failed"

        coros: list[Coroutine[Any, Any, Any]] = [read(), write()]
        if att is not None:
            coros.append(_until_kicked(att))
        end = await _race(*coros)
        with contextlib.suppress(Exception):
            if end is session_closed:
                await wait_for(ws.close(code=1000, message=b"session closed"), 1)
            else:
                log.debug("pollmux: websocket attachment of %s ended: %s", s.id, "displaced" if end is _KICKED else end)
                await wait_for(ws.close(), 1)

    async def resume_handler(self, request: web.Request) -> web.StreamResponse:
        """POST {prefix}/{id}/resume (§14.5)."""
        sid = request.match_info["id"]
        s = self._sessions.get(sid)
        if s is None:
            return _error(404, "session not found")
        try:
            version, recv = parse_resume_request(await _read_bounded(request, MAX_CONNECT_BODY))
        except (_TooLarge, UnicodeDecodeError):
            return _error(400, "malformed resume request")
        except ProtocolError as e:
            return _error(400, str(e))
        if version != PROTOCOL_VERSION:
            return _error(426, f"unsupported protocol_version {version}, this server speaks {PROTOCOL_VERSION}")
        rs = s.rs
        if rs is None:
            return _error(409, "session was not negotiated as resumable")
        if not self._begin_poll(s):
            return _error(410, "session closed")
        try:
            if rs.broken:
                return _error(409, "session is no longer resumable")
            if not s._att.begin_resume():
                return _error(503, "another resume is in progress")
            resumed = rs.resume_out(recv)
            if not resumed:
                log.warning("pollmux: refusing to resume %s from offset %d, outside the replayable range", sid, recv)
                rs.mark_broken()
            up = rs.recv_offset
            s._att.end_resume()
            if not resumed:
                return _error(409, "recv_offset is outside the replayable range")
            log.info("pollmux: session resumed %s (client recv_offset %d, server recv_offset %d)", sid, recv, up)
            return web.json_response({"resumed": True, "recv_offset": up})
        finally:
            self._end_poll(s, True)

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
    "parse_resume_request",
]
