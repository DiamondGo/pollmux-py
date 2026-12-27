"""Interoperability with the Go reference server, pollmux-testserver.

Set POLLMUX_TESTSERVER to the binary, or POLLMUX_SRC to a pollmux checkout to
build it from. Skipped when neither is set.
"""

import asyncio
import os
import random
import subprocess
import tempfile
from pathlib import Path

import httpx
import pytest
from support import RESUMABLE_CASES, echo_check, resume_survives_kills

from pollmux import Connector, Unauthorized, client_session, server_session


@pytest.fixture(scope="session")
def testserver():
    binary = os.environ.get("POLLMUX_TESTSERVER")
    if not binary:
        src = os.environ.get("POLLMUX_SRC")
        if not src:
            pytest.skip("set POLLMUX_TESTSERVER or POLLMUX_SRC to run interop tests")
        binary = str(Path(tempfile.mkdtemp()) / "pollmux-testserver")
        subprocess.run(["go", "build", "-o", binary, "./cmd/pollmux-testserver"], cwd=src, check=True)
    return binary


@pytest.fixture
def server(testserver):
    procs = []

    def start(*args):
        p = subprocess.Popen([testserver, *args], stdout=subprocess.PIPE, text=True)
        procs.append(p)
        line = p.stdout.readline()
        assert line.startswith("LISTEN "), line
        return line.split()[1]

    yield start
    for p in procs:
        p.terminate()
        p.wait(5)


def run(coro):
    asyncio.run(asyncio.wait_for(coro, 60))


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream_download"])
def test_raw_echo(server, stream):
    url = server("-mode", "raw", "-poll-mode", "stream", "-max-send", "65536", "-poll-buffer", "32768")

    async def main():
        conn = await Connector(url, prefer_stream=stream, upload_stream_preference="batch").connect()
        assert conn.response.poll_mode == ("stream" if stream else "batch")
        assert conn.response.upload_stream_mode == ""
        await echo_check(conn, 1 << 20, 10000)
        await conn.close()

    run(main())


@pytest.mark.parametrize("pref", ["", "stream", "batch"], ids=["auto", "stream", "batch"])
def test_upload_modes(server, pref):
    url = server("-mode", "raw", "-poll-mode", "stream")

    async def main():
        conn = await Connector(url, prefer_stream=True, upload_stream_preference=pref).connect()
        assert conn.upload_streamed == (pref != "batch")
        assert conn.transport == ("stream/batch" if pref == "batch" else "stream/stream")
        await echo_check(conn, 1 << 20, 10000)
        await conn.close()

    run(main())


def test_websocket_echo(server):
    url = server("-mode", "yamux-echo", "-websocket")

    async def main():
        conn = await Connector(url, prefer_websocket=True).connect()
        assert conn.transport == "websocket" and not conn.resumable
        sess = client_session(conn)
        st = await sess.open_stream()
        data = random.Random(7).randbytes(600000)
        _, got = await asyncio.gather(st.write(data), st.readexactly(len(data)))
        assert got == data
        await sess.close()
        assert not conn.transport_failed.is_set()

    run(main())


RESUME_ARGS = ("-mode", "raw", "-poll-mode", "stream", "-websocket", "-resume", "-resume-grace", "10s")


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_resumable_echo(server, name, options, transport):
    url = server(*RESUME_ARGS)

    async def main():
        conn = await Connector(url, prefer_resume=True, **options).connect()
        assert conn.resumable and conn.transport == transport
        await echo_check(conn, 1 << 20, 10000)
        await conn.close()

    run(main())


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_resume_survives_kills(server, name, options, transport):
    url = server(*RESUME_ARGS)
    run(resume_survives_kills(url, options, transport))


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_server_close_ends_resumable_conn(server, name, options, transport):
    url = server(*RESUME_ARGS)

    async def main():
        conn = await Connector(url, prefer_resume=True, **options).connect()
        await echo_check(conn, 1000, 100)
        async with httpx.AsyncClient() as http:
            assert (await http.delete(f"{url}/tunnel/{conn.session_id}")).status_code == 200
        await asyncio.wait_for(conn.transport_failed.wait(), 15)
        assert await conn.read() == b""
        await conn.close()

    run(main())


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream_download"])
def test_yamux_echo(server, stream):
    url = server("-mode", "yamux-echo", "-poll-mode", "stream")

    async def one(sess, n):
        data = random.Random(n).randbytes(n)
        st = await sess.open_stream()

        async def send():
            await st.write(data)
            await st.close()

        async def recv():
            got = bytearray()
            while chunk := await st.read():
                got += chunk
            return bytes(got)

        _, got = await asyncio.gather(send(), recv())
        assert got == data

    async def main():
        conn = await Connector(url, prefer_stream=stream).connect()
        assert conn.response.stream_download == stream
        sess = client_session(conn)
        await asyncio.gather(*(one(sess, n) for n in (1, 70000, 600000, 1 << 20)))
        await sess.close()
        assert conn.closed and not conn.transport_failed.is_set()

    run(main())


def test_yamux_accepts_streams(server):
    url = server("-mode", "yamux-open", "-greeting", "hi from go\n")

    async def main():
        conn = await Connector(url).connect()
        sess = server_session(conn)
        st = await sess.accept_stream()
        assert await st.readexactly(11) == b"hi from go\n"
        await st.write(b"pong")
        assert await st.readexactly(4) == b"pong"
        await sess.close()

    run(main())


def test_auth(server):
    url = server("-mode", "raw", "-token", "s3cret")

    async def main():
        with pytest.raises(Unauthorized):
            await Connector(url).connect()
        with pytest.raises(Unauthorized):
            await Connector(url, auth_token="wrong").connect()
        conn = await Connector(url, auth_token="s3cret").connect()
        await echo_check(conn, 1000, 100)
        await conn.close()

    run(main())


def test_server_close_is_transport_failure(server):
    url = server("-mode", "raw", "-poll-mode", "stream")

    async def main():
        conn = await Connector(url, prefer_stream=True).connect()
        import httpx

        async with httpx.AsyncClient() as http:
            resp = await http.delete(f"{url}/tunnel/{conn.session_id}")
            assert resp.status_code == 200
        assert await conn.read() == b""
        await asyncio.wait_for(conn.transport_failed.wait(), 5)
        await conn.close()

    run(main())


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream_download"])
def test_idle_polls_and_leg_rollover(server, stream):
    """Idle 204s (batch) and heartbeats plus End rollovers (stream) keep the session."""
    url = server(
        "-mode", "raw", "-poll-mode", "stream",
        "-poll-timeout", "500ms", "-session-timeout", "2s",
        "-heartbeat", "300ms", "-stream-max-duration", "700ms",
    )

    async def main():
        conn = await Connector(url, prefer_stream=stream).connect()
        for i in range(3):
            await asyncio.sleep(1.2)
            await echo_check(conn, 5000, 1000)
        assert not conn.closed
        await conn.close()

    run(main())
