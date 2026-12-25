"""yamux.json scenarios, with this yamux in the reference's place.

The scenarios record the reference's bytes on the wire. Here the harness
plays the peer, and this implementation must produce exactly what the
reference produced (pollmux-spec vectors/README.md, use 2).
"""

import asyncio
import json
from pathlib import Path

import pytest

from pollmux.yamux import Session, SessionClosed, StreamReset

VECTORS = Path(__file__).resolve().parent.parent / "spec" / "vectors"
SCENARIOS = json.loads((VECTORS / "yamux.json").read_text())["scenarios"]
STEP_TIMEOUT = 5


class PipeEnd:
    """One end of an in-memory byte pipe, with the Transport interface."""

    def __init__(self):
        self.peer = None
        self._buf = bytearray()
        self._ready = asyncio.Event()
        self._eof = False

    @staticmethod
    def pair():
        a, b = PipeEnd(), PipeEnd()
        a.peer, b.peer = b, a
        return a, b

    async def read(self, n=65536):
        while not self._buf:
            if self._eof:
                return b""
            self._ready.clear()
            await self._ready.wait()
        data = bytes(self._buf[:n])
        del self._buf[:n]
        return data

    async def write(self, data):
        if self._eof or self.peer._eof:
            raise ConnectionError("pipe closed")
        self.peer._buf += data
        self.peer._ready.set()
        return len(data)

    async def close(self):
        for end in (self, self.peer):
            end._eof = True
            end._ready.set()


async def read_exactly(end, n):
    out = bytearray()
    while len(out) < n:
        chunk = await end.read(n - len(out))
        if not chunk:
            break
        out += chunk
    return bytes(out)


async def read_all(end):
    out = bytearray()
    while chunk := await end.read():
        out += chunk
    return bytes(out)


async def run_scenario(sc):
    ours, peer = PipeEnd.pair()
    session = Session(ours, client=sc["reference_role"] == "client")
    stream = None
    try:
        for i, step in enumerate(sc["steps"]):
            op, want = step["op"], bytes.fromhex(step.get("hex", ""))
            where = f"step {i} {op}"

            async def do():
                nonlocal stream
                if op == "send":
                    await peer.write(want + bytes(step.get("filler_zeros", 0)))
                elif op == "expect":
                    assert await read_exactly(peer, len(want)) == want, where
                elif op == "expect_closed":
                    got = await read_all(peer)
                    assert got in (b"", want), f"{where}: {got.hex()}"
                elif op == "ref_accept":
                    stream = await session.accept_stream()
                elif op == "ref_open":
                    stream = await session.open_stream()
                elif op == "ref_open_fails":
                    with pytest.raises(SessionClosed):
                        await session.open_stream()
                elif op == "ref_write":
                    await stream.write(want)
                elif op == "ref_read":
                    assert await stream.readexactly(len(want)) == want, where
                elif op == "ref_read_zeros":
                    assert await stream.readexactly(step["count"]) == bytes(step["count"]), where
                elif op == "ref_read_eof":
                    assert await stream.read() == b"", where
                elif op == "ref_read_reset":
                    with pytest.raises(StreamReset):
                        await stream.read()
                elif op == "ref_close":
                    await stream.close()
                else:
                    raise AssertionError(f"unknown op {op}")

            await asyncio.wait_for(do(), STEP_TIMEOUT)
    finally:
        await session.close()


@pytest.mark.parametrize("sc", SCENARIOS, ids=lambda sc: sc["name"])
def test_scenario(sc):
    asyncio.run(run_scenario(sc))
