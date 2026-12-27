"""pollmux client: a reliable byte stream over HTTP (conformance levels L0–L4).

Batch upload and download (§9) are always available. Streamed download (§11)
is used when prefer_stream is set and the server offers it, streamed upload
(§12) per upload_stream_preference, WebSocket (§13) when prefer_websocket is
set, and a resumable session (§14) — which survives its transport breaking —
when prefer_resume is set. The server decides each (§6).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import ssl
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Coroutine

import httpx

from ._compat import wait_for
from .pipe import Pipe
from .protocol import (
    FRAME_ACK,
    FRAME_DATA,
    FRAME_END,
    FRAME_GONE,
    FRAME_HEARTBEAT,
    FRAME_SEQ_DATA,
    HEADER_LOCAL_HEALTH,
    HEADER_RECEIVE_ONLY,
    HEADER_RECV_OFFSET,
    HEADER_SEND_OFFSET,
    HEADER_SEND_ONLY,
    HEADER_SEND_STREAM,
    HEADER_SEND_STREAM_PROBE,
    OFFSET_LEN,
    PROTOCOL_VERSION,
    TRANSPORT_WEBSOCKET,
    ConnectResponse,
    Frame,
    FrameDecoder,
    Limits,
    ProtocolError,
    ProtocolVersionError,
    decode_ws_message,
    encode_frame,
    encode_ws_message,
    parse_offset_header,
)
from .reliable import DEFAULT_MAX_REPLAY_BYTES, NextKind, RelError, Reliable

log = logging.getLogger("pollmux")

DEFAULT_PATH_PREFIX = "/tunnel"
DEFAULT_COALESCE_WINDOW = 0.002
DEFAULT_POLL_GRACE = 10.0
DEFAULT_SEND_TIMEOUT = 15.0
DEFAULT_DIAL_TIMEOUT = 10.0
DEFAULT_DELETE_TIMEOUT = 5.0
DEFAULT_UPLOAD_PROBE_TIMEOUT = 15.0
DEFAULT_MAX_SEND_CHUNK = 512 << 10
# Kept for compatibility: the default Connector.poll_grace.
STREAM_IDLE_GRACE = DEFAULT_POLL_GRACE

UPLOAD_AUTO = ""
UPLOAD_STREAM = "stream"
UPLOAD_BATCH = "batch"

# More than a yamux stream window: the probe must push what made buffering
# proxies hang real traffic (§12.4).
_UPLOAD_PROBE_FILLER_BYTES = (256 << 10) + (4 << 10)
_UPLOAD_PROBE_CHUNK = 32 << 10
_RESUME_INITIAL_BACKOFF = 0.25
_RESUME_MAX_BACKOFF = 2.0
_LEGS_MIN_STABLE = 2.0
_MAX_CONSECUTIVE_FAST_RESUMES = 5
_MAX_CONSECUTIVE_BODY_TIMEOUTS = 3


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


def parse_upload_preference(value: str) -> str:
    """"" (auto), "stream" or "batch", the reference's spellings."""
    if value in ("", "auto"):
        return UPLOAD_AUTO
    if value in (UPLOAD_STREAM, UPLOAD_BATCH):
        return value
    raise ValueError(f'upload stream preference {value!r}: only "", "stream" and "batch" are valid')


@dataclass
class Connector:
    """Dials a pollmux server and returns a Conn.

    The server's limits override anything here that would be more
    aggressive than the server allows (§7). upload_stream_preference is ""
    (probe the path once at connect time, §12.4, and stream only if it
    passes), "stream" (stream without probing) or "batch".
    """

    base_url: str
    path_prefix: str = DEFAULT_PATH_PREFIX
    auth_token: str | None = None
    meta: dict[str, str] = field(default_factory=dict)
    prefer_stream: bool = False
    upload_stream_preference: str = UPLOAD_AUTO
    upload_probe_timeout: float = DEFAULT_UPLOAD_PROBE_TIMEOUT
    prefer_websocket: bool = False
    prefer_resume: bool = False
    max_replay_bytes: int = DEFAULT_MAX_REPLAY_BYTES
    poll_interval: float = 0.0
    poll_grace: float = DEFAULT_POLL_GRACE
    send_timeout: float = DEFAULT_SEND_TIMEOUT
    dial_timeout: float = DEFAULT_DIAL_TIMEOUT
    coalesce_window: float = DEFAULT_COALESCE_WINDOW
    max_send_chunk: int = 0
    verify: bool = True
    local_health: Callable[[], bool] | None = None

    def _url(self, path: str) -> str:
        prefix = self.path_prefix.strip("/")
        base = self.base_url.rstrip("/")
        return f"{base}/{prefix}{path}" if prefix else base + path

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.auth_token}"} if self.auth_token else {}

    def _timeout(self, total: float) -> httpx.Timeout:
        return httpx.Timeout(total, connect=self.dial_timeout or DEFAULT_DIAL_TIMEOUT)

    async def connect(self) -> Conn:
        upload_pref = parse_upload_preference(self.upload_stream_preference)
        http = httpx.AsyncClient(follow_redirects=False, verify=self.verify, timeout=self._timeout(self._send_timeout))
        try:
            prefer_resume, force_batch_upload = self.prefer_resume, False
            while True:
                cr = await self._do_connect(http, upload_pref, prefer_resume, force_batch_upload)
                delete_url = self._url(f"/{cr.session_id}")
                try:
                    self._check(cr)
                except Exception:
                    await _delete(http, delete_url, self._headers())
                    raise
                upload_stream = cr.stream_upload
                if upload_stream and upload_pref == UPLOAD_AUTO:
                    url = self._url(f"/{cr.session_id}/poll")
                    if not await self._probe_upload_stream(http, url):
                        if cr.resumable:
                            log.warning("pollmux: upload-stream probe did not pass; reconnecting with batch uploads")
                            await _delete(http, delete_url, self._headers())
                            prefer_resume, force_batch_upload = cr.batch_resume, True
                            continue
                        log.warning(
                            "pollmux: upload-stream probe did not pass within %ss, falling back to batch uploads — "
                            "a proxy on this path likely buffers a long-lived request body",
                            self._probe_timeout,
                        )
                        upload_stream = False
                conn = Conn(self, http, cr, upload_stream)
                ws = None
                if cr.transport == TRANSPORT_WEBSOCKET:
                    try:
                        ws = await conn._dial_ws()
                    except _LegError as e:
                        await _delete(http, delete_url, self._headers())
                        raise TransportFailed(f"websocket dial failed: {e}") from None
                conn._start(ws)
                return conn
        except BaseException:
            await http.aclose()
            raise

    @property
    def _send_timeout(self) -> float:
        return self.send_timeout or DEFAULT_SEND_TIMEOUT

    @property
    def _probe_timeout(self) -> float:
        return self.upload_probe_timeout or DEFAULT_UPLOAD_PROBE_TIMEOUT

    async def _do_connect(
        self, http: httpx.AsyncClient, upload_pref: str, prefer_resume: bool, force_batch_upload: bool
    ) -> ConnectResponse:
        body: dict[str, Any] = {"protocol_version": PROTOCOL_VERSION, "meta": dict(self.meta)}
        for k, on in (
            ("prefer_stream_mode", self.prefer_stream),
            ("prefer_stream_upload", not force_batch_upload and upload_pref != UPLOAD_BATCH),
            ("prefer_websocket", self.prefer_websocket),
            ("prefer_resume", prefer_resume),
            ("batch_resume", prefer_resume),
        ):
            if on:
                body[k] = True
        if self.poll_interval > 0:
            body["poll_interval_ms"] = int(self.poll_interval * 1000)
        resp = await http.post(self._url("/connect"), json=body, headers=self._headers())
        if resp.status_code == 426:
            raise ProtocolVersionError(resp.text)
        if resp.status_code == 401 or 300 <= resp.status_code < 400:
            raise Unauthorized(resp.status_code, resp.text)
        if resp.status_code != 200:
            raise ConnectError(resp.status_code, resp.text)
        try:
            obj = resp.json()
        except ValueError as e:
            raise ProtocolError(f"connect response: {e}") from None
        return ConnectResponse.from_json(obj)

    def _check(self, cr: ConnectResponse) -> None:
        cr.validate()
        lim = cr.limits
        if cr.transport == TRANSPORT_WEBSOCKET:
            return
        if lim.poll_timeout_ms / 1000 + self.poll_interval >= lim.session_timeout_ms / 1000:
            raise ProtocolError("poll_timeout + poll_interval must stay below session_timeout")
        if (
            cr.resumable
            and not cr.stream_download
            and not cr.stream_upload
            and self.poll_interval >= lim.resume_grace_ms / 1000
        ):
            raise ProtocolError("poll_interval reaches resume_grace: a healthy batch session would expire between polls")

    async def _probe_upload_stream(self, http: httpx.AsyncClient, url: str) -> bool:
        """The connect-time upload probe (§12.4): a real send-stream request of
        filler the server discards, which must be answered 200 in time."""
        headers = self._headers()
        headers.update(
            {HEADER_SEND_STREAM: "true", HEADER_SEND_STREAM_PROBE: "true", "Content-Type": "application/octet-stream"}
        )

        async def body() -> AsyncIterator[bytes]:
            sent = 0
            while sent < _UPLOAD_PROBE_FILLER_BYTES:
                n = min(_UPLOAD_PROBE_CHUNK, _UPLOAD_PROBE_FILLER_BYTES - sent)
                yield encode_frame(Frame(FRAME_DATA, bytes(n)))
                sent += n
            yield encode_frame(Frame(FRAME_END))

        limit = self._probe_timeout
        try:
            resp = await wait_for(
                http.post(url, content=body(), headers=headers, timeout=self._timeout(limit)), limit
            )
        except Exception:
            return False
        return resp.status_code == 200


async def _delete(http: httpx.AsyncClient, url: str, headers: dict[str, str]) -> None:
    with contextlib.suppress(Exception):
        await http.delete(url, headers=headers, timeout=DEFAULT_DELETE_TIMEOUT)


class _LegError(Exception):
    """Why a set of legs ended."""

    GONE = "gone"  # the server says the session is over (410, a Gone frame)
    STATUS = "status"  # a response status the leg cannot work with
    REL = "rel"  # the byte layer caught an inconsistency or the session closed
    BODY_TIMEOUT = "body_timeout"  # a batch download started but did not finish in time
    OTHER = "other"

    def __init__(self, kind: str, message: str, status: int = 0, rel: str = "") -> None:
        super().__init__(message)
        self.kind = kind
        self.status = status
        self.rel = rel

    @property
    def session_gone(self) -> bool:
        return (
            self.kind == self.GONE
            or (self.kind == self.REL and self.rel == RelError.CLOSED)
            or (self.kind == self.STATUS and self.status in (404, 410))
        )

    @classmethod
    def of(cls, e: BaseException) -> _LegError:
        if isinstance(e, _LegError):
            return e
        if isinstance(e, RelError):
            return cls(cls.REL, str(e), rel=e.kind)
        return cls(cls.OTHER, str(e) or type(e).__name__)


def _other(message: str) -> _LegError:
    return _LegError(_LegError.OTHER, message)


def _status_err(status: int, body: str) -> _LegError:
    body = body.strip()
    if status == 410:
        return _LegError(_LegError.GONE, f"session gone: status 410 {body}".rstrip(), status)
    return _LegError(_LegError.STATUS, f"status {status}: {body}" if body else f"status {status}", status)


async def _race(*coros: Coroutine[Any, Any, Any]) -> Any:
    """Run coros until the first ends; cancel the rest; its outcome is ours."""
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    first = next(t for t in tasks if t in done)
    return first.result()


def _jitter(d: float) -> float:
    return d * random.uniform(0.8, 1.2)


class Conn:
    """A pollmux session seen from the client: an ordered byte stream.

    read() returns b"" once the session has ended. transport_failed is set
    when the session ended for any reason other than close() — the server
    closed it, or the transport failed and the session could not be resumed
    — so callers can tell "the link broke" from "I closed it" (§19). A
    resumable session's reads and writes simply wait out a resume.
    """

    def __init__(self, connector: Connector, http: httpx.AsyncClient, cr: ConnectResponse, upload_stream: bool) -> None:
        self._c = connector
        self._http = http
        self.response = cr
        self.upload_streamed = upload_stream
        self.transport_failed = asyncio.Event()
        self._ended = False
        self._closing = False
        self._task: asyncio.Task | None = None
        sid = cr.session_id
        self._poll_url = connector._url(f"/{sid}/poll")
        self._delete_url = connector._url(f"/{sid}")
        self._resume_url = connector._url(f"/{sid}/resume")
        self._ws_url = connector._url(f"/{sid}/ws")
        lim = cr.limits
        max_send = min(lim.max_send_bytes, DEFAULT_MAX_SEND_CHUNK)
        if connector.max_send_chunk > 0:
            max_send = min(lim.max_send_bytes, connector.max_send_chunk)
        self._max_send = max(max_send, 1)
        self._max_frame = max(min(cr.poll_buffer_bytes, lim.max_send_bytes), 1)
        out, inp = Pipe(), Pipe()
        if cr.resumable:
            self._rl = Reliable(out, inp, max_replay=connector.max_replay_bytes)
            if cr.transport != TRANSPORT_WEBSOCKET and not cr.stream_download:
                self._rl.disable_eager_ack()
        else:
            self._rl = Reliable.plain(out, inp)

    @property
    def session_id(self) -> str:
        return self.response.session_id

    @property
    def limits(self) -> Limits:
        return self.response.limits

    @property
    def meta(self) -> dict[str, str]:
        return self.response.meta

    @property
    def resumable(self) -> bool:
        """Whether the session negotiated resume."""
        return self.response.resumable

    @property
    def websocket(self) -> bool:
        return self.response.transport == TRANSPORT_WEBSOCKET

    @property
    def transport(self) -> str:
        """The negotiated transport in one word: "websocket", or the download
        and upload modes, e.g. "stream/batch"."""
        if self.websocket:
            return TRANSPORT_WEBSOCKET

        def mode(s: bool) -> str:
            return "stream" if s else "batch"

        return f"{mode(self.response.stream_download)}/{mode(self.upload_streamed)}"

    @property
    def closed(self) -> bool:
        return self._ended

    # ---- application side ----

    async def read(self, n: int = 65536) -> bytes:
        return await self._rl.inp.read(n)

    async def write(self, data: bytes) -> int:
        if self._ended or self._closing or not self._rl.out.write(data):
            raise TransportFailed("connection closed")
        return len(data)

    async def close(self) -> None:
        """End the session: stop the transport and DELETE it (§15.1)."""
        if self._closing:
            return
        self._closing = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._end(failed=False)
        await _delete(self._http, self._delete_url, self._c._headers())
        await self._http.aclose()

    # ---- lifecycle ----

    def _start(self, ws: Any) -> None:
        self._task = asyncio.create_task(self._run(ws), name="pollmux-conn")

    def _end(self, failed: bool) -> None:
        if self._ended:
            return
        self._ended = True
        if failed and not self._closing:
            self.transport_failed.set()
        self._rl.inp.close()
        self._rl.out.close()

    async def _run(self, ws: Any) -> None:
        failed = True
        try:
            failed = await self._supervise(ws)
        except asyncio.CancelledError:
            failed = False
            raise
        except Exception as e:
            log.debug("pollmux: transport failed: %s", e)
        finally:
            self._end(failed=failed)

    async def _supervise(self, ws: Any) -> bool:
        """Run one set of legs after another: a resumable session is resumed
        after a transport failure (§14.5); anything else ends the session.
        Returns whether the session failed."""
        rl = self._rl
        loop = asyncio.get_running_loop()
        fast = body_timeouts = 0
        while True:
            started = loop.time()
            before = rl.progress()
            try:
                await self._run_legs(ws)
                return False
            except asyncio.CancelledError:
                raise
            except Exception as e:
                err = _LegError.of(e)
            ws = None
            if self._closing:
                return False
            if not rl.resumable:
                log.debug("pollmux: transport of %s ended: %s", self.session_id, err)
                return True
            if err.session_gone:
                log.debug("pollmux: session %s ended: %s", self.session_id, err)
                return True
            if err.kind == _LegError.REL or rl.broken:
                log.warning("pollmux: resumable session is no longer consistent, giving up on it: %s", err)
                return True
            received = rl.progress()[1] != before[1]
            if err.kind == _LegError.BODY_TIMEOUT and not received:
                body_timeouts += 1
                if body_timeouts >= _MAX_CONSECUTIVE_BODY_TIMEOUTS:
                    log.warning(
                        "pollmux: batch poll responses keep timing out before they finish arriving, abandoning "
                        "session; poll_buffer_bytes=%d is likely too large for this link",
                        self._max_frame,
                    )
                    return True
            else:
                body_timeouts = 0
            log.warning("pollmux: transport failed, resuming the session: %s", err)
            try:
                ws = await self._resume()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                e = _LegError.of(e)
                if e.session_gone:
                    log.debug("pollmux: session %s ended: %s", self.session_id, e)
                else:
                    log.warning("pollmux: could not resume the session: %s", e)
                return True
            if loop.time() - started >= _LEGS_MIN_STABLE or rl.progress() != before:
                fast = 0
            else:
                fast += 1
                if fast >= _MAX_CONSECUTIVE_FAST_RESUMES:
                    log.warning(
                        "pollmux: replacement legs failed too quickly after consecutive resumes, abandoning session"
                    )
                    return True
            log.info("pollmux: session resumed (recv_offset %d, unacked %d bytes)", rl.recv_offset, rl.unacked)

    async def _run_legs(self, ws: Any) -> None:
        """One transport's legs, until the first fails. Returns once the
        application side is closed."""
        if ws is not None:
            try:
                await _race(self._ws_read(ws), self._ws_write(ws))
            finally:
                with contextlib.suppress(BaseException):
                    await wait_for(ws.close(), 1)
            return
        down = self._stream_download() if self.response.stream_download else self._batch_download()
        up = self._stream_upload() if self.upload_streamed else self._batch_upload()
        await _race(down, up)

    # ---- resume ----

    async def _resume(self) -> Any:
        """The resume handshake, retried with jittered backoff within the
        grace; a refusal below 500 is final (§14.5)."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.limits.resume_grace_ms / 1000
        backoff = _RESUME_INITIAL_BACKOFF
        while True:
            try:
                server_recv = await self._do_resume()
            except _LegError as e:
                if e.kind == _LegError.GONE or (e.kind == _LegError.STATUS and e.status < 500):
                    raise
                err = e
            except (httpx.HTTPError, OSError, asyncio.TimeoutError) as e:
                err = _LegError.of(e)
            else:
                if not self._rl.resume_out(server_recv):
                    raise _other(f"server's recv_offset {server_recv} is outside what this side can replay")
                if not self.websocket:
                    return None
                try:
                    return await self._dial_ws()
                except _LegError as e:
                    err = e
            if loop.time() >= deadline:
                raise _other(f"resume grace exhausted: {err}")
            log.debug("pollmux: resume attempt failed, retrying: %s", err)
            await asyncio.sleep(_jitter(backoff))
            backoff = min(backoff * 2, _RESUME_MAX_BACKOFF)

    async def _do_resume(self) -> int:
        body = {"protocol_version": PROTOCOL_VERSION, "recv_offset": self._rl.recv_offset}
        resp = await self._http.post(
            self._resume_url, json=body, headers=self._c._headers(), timeout=self._c._timeout(self._c._send_timeout)
        )
        if resp.status_code != 200:
            raise _LegError(_LegError.STATUS, f"status {resp.status_code}: {resp.text.strip()}", resp.status_code)
        try:
            v = resp.json()
        except ValueError as e:
            raise _other(f"resume response: {e}") from None
        if not isinstance(v, dict) or v.get("resumed") is not True:
            raise _LegError(_LegError.STATUS, "server did not resume the session", 409)
        n = v.get("recv_offset")
        if not isinstance(n, int) or isinstance(n, bool) or n < 0:
            raise _other("resume response without recv_offset")
        return n

    # ---- legs ----

    def _download_headers(self) -> dict[str, str]:
        h = self._c._headers()
        h[HEADER_RECEIVE_ONLY] = "true"
        if self._c.local_health is not None:
            h[HEADER_LOCAL_HEALTH] = "ok" if self._c.local_health() else "down"
        return h

    @property
    def _heartbeat(self) -> float:
        return self.limits.heartbeat_interval_ms / 1000

    @property
    def _idle(self) -> float:
        """How long a streamed or WebSocket download may stay silent."""
        return self._heartbeat + (self._c.poll_grace or DEFAULT_POLL_GRACE)

    def _deliver(self, f: Frame) -> None:
        rl = self._rl
        if f.type == FRAME_HEARTBEAT:
            return
        if f.type == FRAME_DATA and not rl.resumable:
            rl.push_in(f.data)
        elif f.type == FRAME_DATA:
            raise _other("server sent an unnumbered data frame on a resumable session")
        elif f.type == FRAME_SEQ_DATA and rl.resumable:
            rl.recv_in(f.offset or 0, f.data)
        elif f.type == FRAME_ACK and rl.resumable:
            rl.ack(f.offset or 0)
        else:
            raise _other(f"unexpected frame type {f.type:#x} on download")

    async def _batch_download(self) -> None:
        rl = self._rl
        resumable = rl.resumable
        limit = self.response.poll_buffer_bytes
        deadline = self.limits.poll_timeout_ms / 1000 + (self._c.poll_grace or DEFAULT_POLL_GRACE)
        if resumable:
            deadline += self._c.dial_timeout or DEFAULT_DIAL_TIMEOUT
        while True:
            headers = self._download_headers()
            if resumable:
                headers[HEADER_RECV_OFFSET] = str(rl.recv_offset)
            got_status = 0

            async def once() -> tuple[int, httpx.Headers, bytes]:
                nonlocal got_status
                async with self._http.stream(
                    "POST", self._poll_url, headers=headers, timeout=self._c._timeout(deadline)
                ) as resp:
                    if resp.status_code not in (200, 204):
                        await resp.aread()
                        raise _status_err(resp.status_code, resp.text)
                    got_status = resp.status_code
                    body = bytearray()
                    async for chunk in resp.aiter_bytes():
                        body += chunk
                        if len(body) > limit:
                            raise _other("poll response exceeds poll_buffer_bytes")
                    return resp.status_code, resp.headers, bytes(body)

            try:
                status, rh, body = await wait_for(once(), deadline)
            except (asyncio.TimeoutError, httpx.TimeoutException) as e:
                if got_status == 200:
                    raise _LegError(_LegError.BODY_TIMEOUT, f"batch poll response body did not finish in time: {e}")
                raise _other(f"batch poll timed out: {e}") from None
            if resumable:
                if status == 200 and not body:
                    raise _other("batch response is 200 with an empty body")
                ack = self._offset(rh, HEADER_RECV_OFFSET)
                if status == 200:
                    rl.recv_in(self._offset(rh, HEADER_SEND_OFFSET), body)
                rl.ack(ack)
            else:
                rl.push_in(body)
            if not body and self._c.poll_interval > 0:
                await asyncio.sleep(self._c.poll_interval)

    @staticmethod
    def _offset(h: httpx.Headers, name: str) -> int:
        try:
            return parse_offset_header(h.get_list(name), name)
        except ProtocolError as e:
            raise _other(str(e)) from None

    async def _stream_download(self) -> None:
        idle = self._idle
        while True:
            async with self._http.stream(
                "POST", self._poll_url, headers=self._download_headers(), timeout=self._c._timeout(idle)
            ) as resp:
                if resp.status_code != 200:
                    await resp.aread()
                    raise _status_err(resp.status_code, resp.text)
                dec = FrameDecoder(self.response.poll_buffer_bytes)
                ended = False
                async for chunk in resp.aiter_bytes():
                    for f in dec.feed(chunk):
                        if f.type == FRAME_END:
                            ended = True
                            break
                        if f.type == FRAME_GONE:
                            raise _LegError(_LegError.GONE, "session gone: gone frame")
                        self._deliver(f)
                    if ended:
                        break
                if not ended and not dec.at_boundary:
                    raise _other("stream leg ended mid-frame")

    async def _batch_upload(self) -> None:
        rl = self._rl
        resumable = rl.resumable
        ack_only = resumable and self.response.stream_download
        if resumable:
            rl.reset_ack()
        base = self._c._headers()
        base.update({HEADER_SEND_ONLY: "true", "Content-Type": "application/octet-stream"})
        poll_timeout = self.limits.poll_timeout_ms / 1000
        timeout = self._c._timeout(self._c._send_timeout)
        while True:
            nx = await rl.next_out(self._max_send, poll_timeout, self._c.coalesce_window)
            if nx.kind is NextKind.CLOSED:
                return
            off, data = (nx.offset, nx.data) if nx.kind is NextKind.DATA else (0, b"")
            due = rl.take_ack() is not None
            if not data and not (due and ack_only):
                continue
            headers = dict(base)
            if resumable:
                headers[HEADER_SEND_OFFSET] = str(off)
                headers[HEADER_RECV_OFFSET] = str(rl.recv_offset)
            resp = await self._http.post(self._poll_url, content=data, headers=headers, timeout=timeout)
            if not resumable:
                if resp.status_code not in (200, 204):
                    raise _status_err(resp.status_code, resp.text)
                continue
            if resp.status_code != 200:
                raise _status_err(resp.status_code, resp.text)
            ack = self._offset(resp.headers, HEADER_RECV_OFFSET)
            if resp.content:
                raise _other("unexpected batch send response body")
            rl.ack(ack)

    async def _stream_upload(self) -> None:
        """One send-stream request after another (§12); returns once the
        application side is closed."""
        while not await self._send_stream_once():
            pass

    async def _send_stream_once(self) -> bool:
        """One send-stream leg; True if it ended because the application closed."""
        rl = self._rl
        loop = asyncio.get_running_loop()
        lim = self.limits
        app_closed = False

        async def body() -> AsyncIterator[bytes]:
            nonlocal app_closed
            deadline = loop.time() + lim.stream_max_duration_ms / 1000
            rl.reset_ack()
            while True:
                nx = await rl.next_out(self._max_frame, self._heartbeat, self._c.coalesce_window)
                if nx.kind is NextKind.CLOSED:
                    app_closed = True
                    yield encode_frame(Frame(FRAME_END))
                    return
                out = bytearray()
                ack = rl.take_ack()
                if ack is not None:
                    out += encode_frame(Frame(FRAME_ACK, offset=ack))
                if nx.kind is NextKind.DATA:
                    if rl.resumable:
                        out += encode_frame(Frame(FRAME_SEQ_DATA, nx.data, nx.offset))
                    else:
                        out += encode_frame(Frame(FRAME_DATA, nx.data))
                elif nx.kind is not NextKind.INTERRUPTED:
                    out += encode_frame(Frame(FRAME_HEARTBEAT))
                if loop.time() > deadline:
                    out += encode_frame(Frame(FRAME_END))
                    yield bytes(out)
                    return
                if out:
                    yield bytes(out)

        headers = self._c._headers()
        headers.update({HEADER_SEND_STREAM: "true", "Content-Type": "application/octet-stream"})
        limit = lim.stream_max_duration_ms / 1000 + self._idle
        try:
            resp = await wait_for(
                self._http.post(self._poll_url, content=body(), headers=headers, timeout=self._c._timeout(limit)),
                limit,
            )
        except asyncio.TimeoutError:
            raise _other("send-stream request timed out") from None
        if resp.status_code != 200:
            raise _status_err(resp.status_code, resp.text)
        return app_closed

    # ---- WebSocket ----

    async def _dial_ws(self) -> Any:
        """GET {prefix}/{id}/ws over an HTTP/1.1 upgrade (§13.1)."""
        from websockets.asyncio.client import connect
        from websockets.exceptions import InvalidStatus

        url = "ws" + self._ws_url[4:] if self._ws_url.startswith("http") else self._ws_url
        ctx = None
        if url.startswith("wss:"):
            ctx = ssl.create_default_context()
            if not self._c.verify:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
        try:
            return await connect(
                url,
                additional_headers=self._c._headers(),
                max_size=self.response.poll_buffer_bytes + 1 + OFFSET_LEN,
                open_timeout=self._c.dial_timeout or DEFAULT_DIAL_TIMEOUT,
                ping_interval=None,
                compression=None,
                ssl=ctx,
            )
        except InvalidStatus as e:
            r = e.response
            raise _status_err(r.status_code, r.body.decode(errors="replace") if r.body else "") from None
        except asyncio.CancelledError:
            raise
        except Exception as e:
            raise _other(f"websocket dial: {e or type(e).__name__}") from None

    async def _ws_read(self, ws: Any) -> None:
        from websockets.exceptions import ConnectionClosed

        idle = self._idle
        while True:
            try:
                msg = await wait_for(ws.recv(), idle)
            except asyncio.TimeoutError:
                raise _other(f"websocket silent for {idle}s") from None
            except ConnectionClosed as e:
                raise _other(f"websocket closed: {e}") from None
            if isinstance(msg, bytes):
                try:
                    f = decode_ws_message(msg)
                except ProtocolError as e:
                    raise _other(str(e)) from None
                self._deliver(f)

    async def _ws_write(self, ws: Any) -> None:
        from websockets.exceptions import ConnectionClosed

        rl = self._rl
        idle = self._idle
        rl.reset_ack()
        while True:
            nx = await rl.next_out(self._max_frame, self._heartbeat, self._c.coalesce_window)
            if nx.kind is NextKind.CLOSED:
                return
            msgs = []
            ack = rl.take_ack()
            if ack is not None:
                msgs.append(encode_ws_message(Frame(FRAME_ACK, offset=ack)))
            if nx.kind is NextKind.DATA:
                if rl.resumable:
                    msgs.append(encode_ws_message(Frame(FRAME_SEQ_DATA, nx.data, nx.offset)))
                else:
                    msgs.append(encode_ws_message(Frame(FRAME_DATA, nx.data)))
            elif nx.kind is not NextKind.INTERRUPTED:
                msgs.append(encode_ws_message(Frame(FRAME_HEARTBEAT)))
            for m in msgs:
                try:
                    await wait_for(ws.send(m), idle)
                except asyncio.TimeoutError:
                    raise _other("websocket write timed out") from None
                except ConnectionClosed as e:
                    raise _other(f"websocket closed: {e}") from None
