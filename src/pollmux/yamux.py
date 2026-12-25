"""asyncio yamux, compatible with hashicorp/yamux v0.1.2 as pollmux runs it.

Implements the wire format of hashicorp/yamux's spec.md within the
constraints of pollmux-spec YAMUX_PROFILE.md: both opening and accepting
streams, 256 KiB fixed windows returned at half, half-close, RST, Ping
replies (never Pings of its own) and GoAway.
"""

from __future__ import annotations

import asyncio
import logging
import struct
from typing import Protocol

log = logging.getLogger("pollmux.yamux")

VERSION = 0

TYPE_DATA = 0x0
TYPE_WINDOW_UPDATE = 0x1
TYPE_PING = 0x2
TYPE_GO_AWAY = 0x3

FLAG_SYN = 0x1
FLAG_ACK = 0x2
FLAG_FIN = 0x4
FLAG_RST = 0x8

GO_AWAY_NORMAL = 0
GO_AWAY_PROTOCOL_ERROR = 1
GO_AWAY_INTERNAL_ERROR = 2

HEADER_LEN = 12
WINDOW = 256 << 10
ACCEPT_BACKLOG = 256
MAX_DATA_FRAME = 64 << 10

_header = struct.Struct(">BBHII")


def encode_header(type_: int, flags: int, stream_id: int, length: int) -> bytes:
    return _header.pack(VERSION, type_, flags, stream_id, length)


class Transport(Protocol):
    async def read(self, n: int = ...) -> bytes: ...
    async def write(self, data: bytes) -> int: ...
    async def close(self) -> None: ...


class SessionClosed(Exception):
    """The yamux session has ended."""


class StreamReset(Exception):
    """The stream was reset (RST)."""


class StreamClosed(Exception):
    """Writing to a stream after closing it."""


class _ProtocolViolation(Exception):
    pass


class Stream:
    """One yamux stream. read() returns b"" at end of stream."""

    def __init__(self, session: Session, stream_id: int) -> None:
        self._s = session
        self.id = stream_id
        self._buf = bytearray()
        self._recv_window = WINDOW
        self._unreturned = 0
        self._send_window = WINDOW
        self._local_fin = False
        self._remote_fin = False
        self._reset = False
        self._readable = asyncio.Event()
        self._writable = asyncio.Event()
        self._writable.set()

    def _notify(self) -> None:
        self._readable.set()
        self._writable.set()

    async def read(self, n: int = 65536) -> bytes:
        while True:
            if self._reset:
                raise StreamReset(f"stream {self.id} reset")
            if self._buf:
                break
            if self._remote_fin or self._s.closed:
                return b""
            self._readable.clear()
            await self._readable.wait()
        data = bytes(self._buf[:n])
        del self._buf[:n]
        self._unreturned += len(data)
        if self._unreturned >= WINDOW // 2 and not self._s.closed:
            delta, self._unreturned = self._unreturned, 0
            self._recv_window += delta
            await self._s._send(encode_header(TYPE_WINDOW_UPDATE, 0, self.id, delta))
        return data

    async def readexactly(self, n: int) -> bytes:
        out = bytearray()
        while len(out) < n:
            chunk = await self.read(n - len(out))
            if not chunk:
                raise EOFError(f"stream {self.id} ended after {len(out)} of {n} bytes")
            out += chunk
        return bytes(out)

    async def write(self, data: bytes) -> int:
        view = memoryview(data)
        while view:
            if self._reset:
                raise StreamReset(f"stream {self.id} reset")
            if self._local_fin:
                raise StreamClosed(f"stream {self.id} closed for writing")
            if self._s.closed:
                raise SessionClosed()
            if self._send_window == 0:
                self._writable.clear()
                await self._writable.wait()
                continue
            n = min(len(view), self._send_window, MAX_DATA_FRAME)
            self._send_window -= n
            await self._s._send(encode_header(TYPE_DATA, 0, self.id, n) + bytes(view[:n]))
            view = view[n:]
        return len(data)

    async def close(self) -> None:
        """Half-close: send FIN. Reading continues until the peer's FIN."""
        if self._local_fin or self._reset or self._s.closed:
            return
        self._local_fin = True
        await self._s._send(encode_header(TYPE_WINDOW_UPDATE, FLAG_FIN, self.id, 0))
        self._maybe_forget()

    async def reset(self) -> None:
        """Abort the stream in both directions (RST)."""
        if self._reset or self._s.closed:
            return
        self._reset = True
        self._notify()
        self._s._streams.pop(self.id, None)
        await self._s._send(encode_header(TYPE_WINDOW_UPDATE, FLAG_RST, self.id, 0))

    def _maybe_forget(self) -> None:
        if self._local_fin and self._remote_fin:
            self._s._streams.pop(self.id, None)

    def _on_flags(self, flags: int) -> None:
        if flags & FLAG_FIN:
            self._remote_fin = True
            self._readable.set()
            self._maybe_forget()
        if flags & FLAG_RST:
            self._reset = True
            self._notify()
            self._s._streams.pop(self.id, None)


class Session:
    """A yamux session over a byte transport.

    client=True opens odd stream IDs (the yamux client); client=False opens
    even ones. Either side may both open and accept.
    """

    def __init__(self, transport: Transport, *, client: bool) -> None:
        self._t = transport
        self._next_id = 1 if client else 2
        self._streams: dict[int, Stream] = {}
        self._accept: asyncio.Queue[Stream | None] = asyncio.Queue()
        self._backlog = 0
        self._remote_go_away = False
        self._closed = asyncio.Event()
        self._write_lock = asyncio.Lock()
        self._rbuf = bytearray()
        self._recv_task = asyncio.create_task(self._recv_loop(), name="yamux-recv")

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def wait_closed(self) -> None:
        await self._closed.wait()

    async def open_stream(self) -> Stream:
        if self.closed:
            raise SessionClosed()
        if self._remote_go_away:
            raise SessionClosed("remote sent GoAway")
        sid = self._next_id
        self._next_id += 2
        st = Stream(self, sid)
        self._streams[sid] = st
        await self._send(encode_header(TYPE_WINDOW_UPDATE, FLAG_SYN, sid, 0))
        return st

    async def accept_stream(self) -> Stream:
        if self.closed and self._accept.empty():
            raise SessionClosed()
        st = await self._accept.get()
        if st is None:
            self._accept.put_nowait(None)
            raise SessionClosed()
        self._backlog -= 1
        return st

    async def close(self) -> None:
        """End the session by closing the transport (no GoAway, §2.6.1)."""
        self._recv_task.cancel()
        await self._terminate()

    async def go_away(self) -> None:
        """Tell the peer to open no more streams (GoAway normal)."""
        await self._send(encode_header(TYPE_GO_AWAY, 0, 0, GO_AWAY_NORMAL))

    async def _send(self, frame: bytes) -> None:
        if self.closed:
            raise SessionClosed()
        async with self._write_lock:
            await self._t.write(frame)

    async def _terminate(self) -> None:
        if self.closed:
            return
        self._closed.set()
        for st in list(self._streams.values()):
            st._notify()
        self._streams.clear()
        self._accept.put_nowait(None)
        try:
            await self._t.close()
        except Exception as e:
            log.debug("yamux: closing transport: %s", e)

    async def _read_exactly(self, n: int) -> bytes:
        while len(self._rbuf) < n:
            chunk = await self._t.read(max(n - len(self._rbuf), 65536))
            if not chunk:
                raise EOFError
            self._rbuf += chunk
        data = bytes(self._rbuf[:n])
        del self._rbuf[:n]
        return data

    async def _recv_loop(self) -> None:
        try:
            while True:
                hdr = await self._read_exactly(HEADER_LEN)
                version, type_, flags, sid, length = _header.unpack(hdr)
                if version != VERSION or type_ > TYPE_GO_AWAY:
                    log.debug("yamux: invalid header %s", hdr.hex())
                    return
                if type_ == TYPE_DATA:
                    await self._on_data(flags, sid, length)
                elif type_ == TYPE_WINDOW_UPDATE:
                    st = await self._stream_for(flags, sid)
                    if st is not None:
                        st._send_window += length
                        st._writable.set()
                        st._on_flags(flags)
                elif type_ == TYPE_PING:
                    if flags & FLAG_SYN:
                        await self._send(encode_header(TYPE_PING, FLAG_ACK, 0, length))
                elif length == GO_AWAY_NORMAL:
                    self._remote_go_away = True
                else:
                    log.debug("yamux: peer sent GoAway(%d)", length)
                    return
        except _ProtocolViolation as e:
            log.debug("yamux: protocol violation: %s", e)
            try:
                await self._t.write(encode_header(TYPE_GO_AWAY, 0, 0, GO_AWAY_PROTOCOL_ERROR))
            except Exception:
                pass
        except (EOFError, ConnectionError, SessionClosed):
            pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.debug("yamux: transport error: %s", e)
        finally:
            if not self.closed:
                await asyncio.shield(self._terminate())

    async def _stream_for(self, flags: int, sid: int) -> Stream | None:
        if flags & FLAG_SYN:
            if sid in self._streams:
                raise _ProtocolViolation(f"duplicate SYN for stream {sid}")
            if self._backlog >= ACCEPT_BACKLOG:
                await self._send(encode_header(TYPE_WINDOW_UPDATE, FLAG_RST, sid, 0))
                return None
            st = Stream(self, sid)
            self._streams[sid] = st
            self._backlog += 1
            self._accept.put_nowait(st)
            await self._send(encode_header(TYPE_WINDOW_UPDATE, FLAG_ACK, sid, 0))
            return st
        return self._streams.get(sid)

    async def _on_data(self, flags: int, sid: int, length: int) -> None:
        st = await self._stream_for(flags, sid)
        if st is not None and length > st._recv_window:
            raise _ProtocolViolation(f"stream {sid} received {length} bytes beyond its window")
        payload = await self._read_exactly(length) if length else b""
        if st is None:
            return
        if payload and not st._remote_fin and not st._reset:
            st._recv_window -= len(payload)
            st._buf += payload
            st._readable.set()
        st._on_flags(flags)


def client_session(transport: Transport) -> Session:
    """The session for the end that opens streams (yamux client)."""
    return Session(transport, client=True)


def server_session(transport: Transport) -> Session:
    """The session for the end that accepts streams (yamux server)."""
    return Session(transport, client=False)
