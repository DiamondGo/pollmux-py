"""Wire-level definitions of the pollmux protocol (pollmux-spec PROTOCOL.md)."""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Any, Iterator

PROTOCOL_VERSION = 1

HEADER_SEND_ONLY = "X-Send-Only"
HEADER_RECEIVE_ONLY = "X-Receive-Only"
HEADER_SEND_STREAM = "X-Send-Stream"
HEADER_SEND_STREAM_PROBE = "X-Send-Stream-Probe"
HEADER_LOCAL_HEALTH = "X-Local-Health"
HEADER_SEND_OFFSET = "X-Send-Offset"
HEADER_RECV_OFFSET = "X-Recv-Offset"

POLL_MODE_BATCH = "batch"
POLL_MODE_STREAM = "stream"
TRANSPORT_WEBSOCKET = "websocket"

DEFAULT_POLL_BUFFER_BYTES = 256 << 10

FRAME_DATA = 0x01
FRAME_HEARTBEAT = 0x02
FRAME_END = 0x03
FRAME_GONE = 0x04
FRAME_ACK = 0x05
FRAME_SEQ_DATA = 0x06

FRAME_HEADER_LEN = 5
OFFSET_LEN = 8


class ProtocolError(Exception):
    """The peer violated the protocol."""


class ProtocolVersionError(ProtocolError):
    """The server does not speak this protocol version (426). Do not retry."""


class FrameTooLarge(ProtocolError):
    """A frame's length field exceeded the bound for its type."""


@dataclass(frozen=True)
class Frame:
    type: int
    data: bytes = b""
    offset: int | None = None


def frame_payload(f: Frame) -> bytes:
    if f.type == FRAME_ACK:
        return struct.pack(">Q", f.offset or 0)
    if f.type == FRAME_SEQ_DATA:
        return struct.pack(">Q", f.offset or 0) + f.data
    return f.data


def encode_frame(f: Frame) -> bytes:
    """Encode a stream frame (§10): type u8, length u32 BE, payload."""
    payload = frame_payload(f)
    return struct.pack(">BI", f.type, len(payload)) + payload


def _payload_bound(frame_type: int, max_payload: int) -> int:
    if frame_type == FRAME_ACK:
        return OFFSET_LEN
    if frame_type == FRAME_SEQ_DATA:
        return max_payload + OFFSET_LEN
    return max_payload


def _parse_payload(frame_type: int, payload: bytes) -> Frame:
    if frame_type in (FRAME_ACK, FRAME_SEQ_DATA):
        if len(payload) < OFFSET_LEN:
            raise ProtocolError(f"frame type {frame_type:#x} shorter than its offset")
        (offset,) = struct.unpack(">Q", payload[:OFFSET_LEN])
        if frame_type == FRAME_ACK:
            if len(payload) != OFFSET_LEN:
                raise ProtocolError("ack frame payload must be 8 bytes")
            return Frame(FRAME_ACK, b"", offset)
        return Frame(FRAME_SEQ_DATA, payload[OFFSET_LEN:], offset)
    return Frame(frame_type, payload)


class FrameDecoder:
    """Incremental decoder for a streamed body of frames.

    feed() bytes as they arrive and iterate the complete frames. Lengths are
    checked against max_payload as soon as a header is complete, before the
    payload is buffered.
    """

    def __init__(self, max_payload: int) -> None:
        self.max_payload = max_payload
        self._buf = bytearray()

    def feed(self, data: bytes) -> Iterator[Frame]:
        self._buf += data
        while len(self._buf) >= FRAME_HEADER_LEN:
            frame_type, n = struct.unpack(">BI", self._buf[:FRAME_HEADER_LEN])
            if n > _payload_bound(frame_type, self.max_payload):
                raise FrameTooLarge(f"frame type {frame_type:#x} length {n}")
            if len(self._buf) < FRAME_HEADER_LEN + n:
                return
            payload = bytes(self._buf[FRAME_HEADER_LEN : FRAME_HEADER_LEN + n])
            del self._buf[: FRAME_HEADER_LEN + n]
            yield _parse_payload(frame_type, payload)

    @property
    def at_boundary(self) -> bool:
        """Whether the bytes fed so far end exactly at a frame boundary."""
        return not self._buf


def parse_offset_header(values: list[str], name: str) -> int:
    """A batch offset header (§14.7): exactly one, decimal digits, u64."""
    if len(values) != 1:
        raise ProtocolError(f"expected exactly one {name} header")
    s = values[0]
    if not s or not s.isascii() or not s.isdigit() or int(s) >= 1 << 64:
        raise ProtocolError(f"invalid {name}: {s!r}")
    return int(s)


WS_TYPES = (FRAME_DATA, FRAME_HEARTBEAT, FRAME_ACK, FRAME_SEQ_DATA)


def encode_ws_message(f: Frame) -> bytes:
    """Encode a binary WebSocket message (§13.2): type byte, then payload."""
    if f.type not in WS_TYPES:
        raise ValueError(f"frame type {f.type:#x} is not used on WebSocket")
    return bytes([f.type]) + frame_payload(f)


def decode_ws_message(msg: bytes) -> Frame:
    if not msg:
        raise ProtocolError("empty WebSocket message")
    if msg[0] not in WS_TYPES:
        raise ProtocolError(f"WebSocket message type {msg[0]:#x} not allowed")
    return _parse_payload(msg[0], msg[1:])


@dataclass(frozen=True)
class Limits:
    max_send_bytes: int = 0
    poll_timeout_ms: int = 0
    session_timeout_ms: int = 0
    poll_buffer_bytes: int = 0
    heartbeat_interval_ms: int = 0
    stream_max_duration_ms: int = 0
    resume_grace_ms: int = 0

    @classmethod
    def from_json(cls, obj: Any) -> Limits:
        obj = obj if isinstance(obj, dict) else {}
        names = cls.__dataclass_fields__
        return cls(**{k: int(v) for k, v in obj.items() if k in names and isinstance(v, int)})


@dataclass(frozen=True)
class ConnectResponse:
    session_id: str
    limits: Limits
    protocol_version: int = 0
    meta: dict[str, str] = field(default_factory=dict)
    poll_mode: str = POLL_MODE_BATCH
    upload_stream_mode: str = ""
    transport: str = ""
    resumable: bool = False
    batch_resume: bool = False

    @classmethod
    def from_json(cls, obj: Any) -> ConnectResponse:
        if not isinstance(obj, dict):
            raise ProtocolError("connect response is not a JSON object")
        poll_mode = obj.get("poll_mode") or POLL_MODE_BATCH
        if poll_mode != POLL_MODE_STREAM:
            poll_mode = POLL_MODE_BATCH
        meta = obj.get("meta") or {}
        return cls(
            session_id=str(obj.get("session_id") or ""),
            limits=Limits.from_json(obj.get("limits")),
            protocol_version=int(obj.get("protocol_version") or 0),
            meta={str(k): str(v) for k, v in meta.items()} if isinstance(meta, dict) else {},
            poll_mode=poll_mode,
            upload_stream_mode=obj.get("upload_stream_mode") or "",
            transport=obj.get("transport") or "",
            resumable=bool(obj.get("resumable")),
            batch_resume=bool(obj.get("batch_resume")),
        )

    @property
    def stream_download(self) -> bool:
        return self.transport != TRANSPORT_WEBSOCKET and self.poll_mode == POLL_MODE_STREAM

    @property
    def stream_upload(self) -> bool:
        return self.transport != TRANSPORT_WEBSOCKET and self.upload_stream_mode == POLL_MODE_STREAM

    def validate(self) -> None:
        """Client validation of a 200 connect response (§5.4, §7.2)."""
        if not self.session_id:
            raise ProtocolError("connect response has no session_id")
        if self.protocol_version not in (0, PROTOCOL_VERSION):
            raise ProtocolVersionError(f"server speaks protocol_version {self.protocol_version}")
        lim = self.limits
        if lim.max_send_bytes <= 0 or lim.poll_timeout_ms <= 0 or lim.session_timeout_ms <= 0:
            raise ProtocolError(f"invalid limits {lim}")
        if self.transport == TRANSPORT_WEBSOCKET:
            if lim.heartbeat_interval_ms <= 0:
                raise ProtocolError("websocket transport without heartbeat_interval_ms")
        elif self.stream_download or self.stream_upload:
            if lim.heartbeat_interval_ms <= 0 or lim.stream_max_duration_ms <= 0:
                raise ProtocolError("streamed direction without heartbeat/stream limits")
        if self.resumable:
            if lim.resume_grace_ms <= 0:
                raise ProtocolError("resumable session without resume_grace_ms")
            if self.transport != TRANSPORT_WEBSOCKET and not (
                self.batch_resume or (self.stream_download and self.stream_upload)
            ):
                raise ProtocolError("resumable session over transports this client cannot resume")

    @property
    def poll_buffer_bytes(self) -> int:
        return self.limits.poll_buffer_bytes or DEFAULT_POLL_BUFFER_BYTES
