"""pollmux for Python: the pollmux wire protocol and a yamux session on top.

Implements pollmux-spec conformance levels L0 (batch) and L1 (streamed
download) as a client, L0–L2 as a server (pollmux.server, needs aiohttp),
and yamux compatible with the Go reference.
"""

from .client import Conn, ConnectError, Connector, TransportFailed, Unauthorized
from .protocol import PROTOCOL_VERSION, ProtocolError, ProtocolVersionError
from .yamux import Session, SessionClosed, Stream, StreamReset, client_session, server_session

__version__ = "0.1.0.dev0"

__all__ = [
    "PROTOCOL_VERSION",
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
    "server_session",
]
