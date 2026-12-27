"""The resumable byte layer (§14), shared by both ends.

Each direction is a cumulative byte count. Bytes taken from out get
consecutive offsets and stay in the replay buffer until the peer
acknowledges them; a resume rewinds the send cursor to what the peer says it
has. Received bytes are written to inp only where they extend recv_offset: a
replayed duplicate is dropped, a gap is fatal.

A non-resumable session uses the same type in plain mode: nothing is
retained, numbered or acknowledged, so every leg is written once.
"""

from __future__ import annotations

import asyncio
import enum
import logging
from dataclasses import dataclass

from .pipe import Pipe, Wait

log = logging.getLogger("pollmux")

DEFAULT_MAX_REPLAY_BYTES = 16 << 20
# Half a yamux stream window: received bytes that prompt an early ack.
ACK_EAGER_BYTES = 128 << 10


class RelError(Exception):
    """The byte layer caught an inconsistency, or the session closed."""

    GAP = "resumable stream has a gap: peer skipped bytes"
    BAD_ACK = "peer acknowledged bytes that were never sent"
    CLOSED = "session closed"

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class NextKind(enum.Enum):
    DATA = "data"
    TIMEOUT = "timeout"
    CLOSED = "closed"
    INTERRUPTED = "interrupted"
    KICKED = "kicked"


@dataclass(frozen=True)
class Next:
    """What Reliable.next_out produced: DATA carries offset and bytes."""

    kind: NextKind
    offset: int = 0
    data: bytes = b""


_TIMEOUT = Next(NextKind.TIMEOUT)
_CLOSED = Next(NextKind.CLOSED)
_INTERRUPTED = Next(NextKind.INTERRUPTED)
_KICKED = Next(NextKind.KICKED)


class Attachment:
    """One handler's claim on a direction of a resumable session (§14.6).

    The event loop runs one handler at a time, so a handler that checks
    kicked right before touching the reliable layer, with no await in
    between, can never act after kick() returned.
    """

    def __init__(self) -> None:
        self.kicked = False
        self._event = asyncio.Event()

    def kick(self) -> None:
        self.kicked = True
        self._event.set()

    async def wait_kicked(self) -> None:
        await self._event.wait()


class Reliable:
    def __init__(self, out: Pipe, inp: Pipe, *, resumable: bool = True, max_replay: int = 0) -> None:
        self.out = out
        self.inp = inp
        self.resumable = resumable
        self.max_replay = max_replay or DEFAULT_MAX_REPLAY_BYTES
        self.ack_eager = ACK_EAGER_BYTES if resumable else 0
        self.send_offset = 0
        self.acked_offset = 0
        self.sent_cursor = 0
        self._replay = bytearray()
        self.broken = not resumable
        self.recv_offset = 0
        self._last_ack = 0

    @classmethod
    def plain(cls, out: Pipe, inp: Pipe) -> Reliable:
        """Plain mode for a non-resumable session."""
        return cls(out, inp, resumable=False)

    def disable_eager_ack(self) -> None:
        """For a receive direction whose every request or response already
        carries the cumulative ack (batch)."""
        self.ack_eager = 0

    def mark_broken(self) -> None:
        self.broken = True
        self._replay = bytearray()
        self.acked_offset = self.send_offset
        self.sent_cursor = self.send_offset

    async def next_out(
        self, n: int, timeout: float, coalesce: float, att: Attachment | None = None
    ) -> Next:
        """The next chunk to send and its offset: pending replay first, then
        out. Only one caller per direction at a time. A kicked attachment
        gets KICKED once its wait ends; whoever kicks it interrupts out."""
        if att is not None and att.kicked:
            return _KICKED
        if not self.broken and self.sent_cursor < self.send_offset:
            start = self.sent_cursor - self.acked_offset
            data = bytes(self._replay[start : start + n])
            off = self.sent_cursor
            self.sent_cursor += len(data)
            return Next(NextKind.DATA, off, data)
        w = await self.out.wait_available(n, timeout, coalesce)
        if att is not None and att.kicked:
            return _KICKED
        if w is Wait.TIMEOUT:
            return _TIMEOUT
        if w is Wait.CLOSED:
            return _CLOSED
        if w is Wait.INTERRUPTED:
            return _INTERRUPTED
        data = self.out.take(n)
        if not data:
            return _TIMEOUT
        off = self.send_offset
        self.send_offset += len(data)
        self.sent_cursor = self.send_offset
        if not self.broken:
            self._replay += data
            if len(self._replay) > self.max_replay:
                log.warning(
                    "pollmux: replay buffer passed %d bytes; the session is no longer resumable", self.max_replay
                )
                self.mark_broken()
        return Next(NextKind.DATA, off, data)

    def recv_in(self, off: int, p: bytes) -> None:
        """Accept numbered data from the peer."""
        if off > self.recv_offset:
            self.mark_broken()
            raise RelError(RelError.GAP)
        if off + len(p) <= self.recv_offset:
            return
        p = p[self.recv_offset - off :]
        if not self.inp.write(p):
            raise RelError(RelError.CLOSED)
        self.recv_offset += len(p)
        if self.ack_eager and self.recv_offset - self._last_ack >= self.ack_eager:
            self.out.interrupt()

    def push_in(self, p: bytes) -> None:
        """Accept unnumbered data (plain mode)."""
        if p and not self.inp.write(p):
            raise RelError(RelError.CLOSED)

    def ack(self, n: int) -> None:
        """The peer's cumulative acknowledgement."""
        if n > self.send_offset:
            self.mark_broken()
            raise RelError(RelError.BAD_ACK)
        if self.broken or n <= self.acked_offset:
            return
        del self._replay[: n - self.acked_offset]
        self.acked_offset = n
        if self.sent_cursor < n:
            self.sent_cursor = n

    def take_ack(self) -> int | None:
        """The offset to acknowledge, if it moved since the last one taken."""
        if not self.resumable or self.recv_offset == self._last_ack:
            return None
        self._last_ack = self.recv_offset
        return self.recv_offset

    def reset_ack(self) -> None:
        """A fresh attachment opens with an ack even if one was already sent."""
        self._last_ack = 0

    def resume_out(self, peer_recv: int) -> bool:
        """Rewind the send side to what the peer has; False if that is
        outside [acked, sent] or the layer is broken."""
        if self.broken or peer_recv < self.acked_offset or peer_recv > self.send_offset:
            return False
        del self._replay[: peer_recv - self.acked_offset]
        self.acked_offset = peer_recv
        self.sent_cursor = peer_recv
        return True

    def rewind_to_acked(self) -> None:
        """Resend everything unacknowledged next (batch download, §14.7)."""
        if not self.broken:
            self.sent_cursor = self.acked_offset

    def progress(self) -> tuple[int, int]:
        """(acked, received): evidence of progress the peer has seen."""
        return self.acked_offset, self.recv_offset

    @property
    def unacked(self) -> int:
        return len(self._replay)
