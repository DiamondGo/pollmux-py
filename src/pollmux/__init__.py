"""pollmux for Python: the pollmux wire protocol and a yamux session on top.

Implements every pollmux-spec conformance level, L0 (batch) through L4
(resumable sessions), as a client and as a server (pollmux.server, needs
aiohttp), and yamux compatible with the Go reference.
"""

from .client import (
    UPLOAD_AUTO,
    UPLOAD_BATCH,
    UPLOAD_STREAM,
    Conn,
    ConnectError,
    Connector,
    TransportFailed,
    Unauthorized,
    parse_upload_preference,
)
from .protocol import PROTOCOL_VERSION, ProtocolError, ProtocolVersionError
from .yamux import Session, SessionClosed, Stream, StreamReset, client_session, server_session

__version__ = "0.2.0"

__all__ = [
    "PROTOCOL_VERSION",
    "UPLOAD_AUTO",
    "UPLOAD_BATCH",
    "UPLOAD_STREAM",
    "Conn",
    "ConnectError",
    "Connector",
    "ProtocolError",
    "ProtocolVersionError",
    "Session",
    "SessionClosed",
    "Stream",
    "StreamReset",
    "TransportFailed",
    "Unauthorized",
    "client_session",
    "parse_upload_preference",
    "server_session",
]
