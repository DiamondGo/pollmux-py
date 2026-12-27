"""The pollmux server, in process, against the spec vectors and this package's client."""

import asyncio
import contextlib
import json
import random
from pathlib import Path

import httpx
import pytest
from aiohttp import web
from support import RESUMABLE_CASES, echo_check, resume_survives_kills

from pollmux import Connector, Unauthorized, client_session, server_session
from pollmux.server import DisconnectReason, Hooks, Server, ServerConfig, StatusError
from pollmux.testserver import parse_duration

VECTORS = Path(__file__).resolve().parent.parent / "spec" / "vectors"


def run(coro):
    asyncio.run(asyncio.wait_for(coro, 60))


@contextlib.asynccontextmanager
async def serving(config=None, hooks=None):
    server = Server(config, hooks)
    app = web.Application()
    server.add_routes(app)
    runner = web.AppRunner(app, handler_cancellation=True, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield server, f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


def echo_hooks(**kw):
    tasks = set()

    async def echo(s):
        while data := await s.read():
            await s.write(data)
        await s.close()

    async def on_connect(s, _meta):
        t = asyncio.create_task(echo(s))
        tasks.add(t)
        t.add_done_callback(tasks.discard)

    return Hooks(on_connect=on_connect, **kw)


def connect_cases():
    return json.loads((VECTORS / "connect.json").read_text())["cases"]


def test_connect_vectors():
    cases = connect_cases()
    assert len(cases) > 250

    async def main():
        async with contextlib.AsyncExitStack() as stack:
            urls = {}
            for c in cases:
                key = json.dumps(c["server"], sort_keys=True)
                if key not in urls:
                    _, urls[key] = await stack.enter_async_context(serving(ServerConfig(**c["server"])))
            async with httpx.AsyncClient() as http:
                for c in cases:
                    url = urls[json.dumps(c["server"], sort_keys=True)]
                    resp = await http.post(
                        url + "/tunnel/connect",
                        content=c["request_body"],
                        headers={"Content-Type": "application/json"},
                    )
                    got = {"status": resp.status_code}
                    if resp.status_code == 200:
                        body = resp.json()
                        assert body["protocol_version"] == 1
                        assert len(body["session_id"]) == 32
                        int(body["session_id"], 16)
                        for k in ("poll_mode", "upload_stream_mode", "transport", "resumable", "batch_resume"):
                            if k in body:
                                got[k] = body[k]
                        got["limits"] = body["limits"]
                        if body.get("meta"):
                            got["meta"] = body["meta"]
                    assert got == c["response"], c["name"]

    run(main())


@pytest.mark.parametrize(
    "body",
    ['{"protocol_version":"1"}', '{"protocol_version":1,"meta":{"a":1}}', "[1]", '{"prefer_stream_mode":1}'],
)
def test_connect_rejects_mistyped_fields(body):
    async def main():
        async with serving() as (_, url):
            async with httpx.AsyncClient() as http:
                assert (await http.post(url + "/tunnel/connect", content=body)).status_code == 400

    run(main())


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream_download"])
def test_echo_with_client(stream):
    async def main():
        cfg = ServerConfig(poll_mode="stream", max_send_bytes=65536, poll_buffer_bytes=32768)
        async with serving(cfg, echo_hooks()) as (server, url):
            conn = await Connector(url, prefer_stream=stream).connect()
            assert conn.response.poll_mode == ("stream" if stream else "batch")
            await echo_check(conn, 1 << 20, 10000)
            await conn.close()
            await asyncio.sleep(0.05)
            assert server.sessions() == []

    run(main())


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream_download"])
def test_yamux_both_directions(stream):
    async def main():
        opened = asyncio.get_running_loop().create_future()

        async def on_connect(s, _meta):
            async def serve():
                sess = client_session(s)
                st = await sess.open_stream()
                await st.write(b"greeting")
                opened.set_result(None)
                while data := await st.read():
                    await st.write(data)
                await st.close()

            asyncio.get_running_loop().create_task(serve())

        async with serving(ServerConfig(poll_mode="stream"), Hooks(on_connect=on_connect)) as (_, url):
            conn = await Connector(url, prefer_stream=stream).connect()
            sess = server_session(conn)
            st = await sess.accept_stream()
            assert await st.readexactly(8) == b"greeting"
            await echo_check(st, 300000, 7000)
            await sess.close()
            await conn.close()

    run(main())


def test_authenticate():
    async def authenticate(request, req):
        token = request.headers.get("Authorization")
        if token == "Bearer forbidden":
            raise StatusError(403, "not you")
        if token != "Bearer good":
            raise ValueError("bad token")
        return {"role": "server-chosen"}

    async def main():
        async with serving(hooks=echo_hooks(authenticate=authenticate)) as (_, url):
            with pytest.raises(Unauthorized):
                await Connector(url, auth_token="bad").connect()
            async with httpx.AsyncClient() as http:
                resp = await http.post(
                    url + "/tunnel/connect",
                    json={"protocol_version": 1},
                    headers={"Authorization": "Bearer forbidden"},
                )
                assert resp.status_code == 403
                assert resp.json() == {"error": "not you"}
            conn = await Connector(url, auth_token="good", meta={"role": "mine", "x": "y"}).connect()
            assert conn.meta == {"role": "server-chosen", "x": "y"}
            await echo_check(conn, 1000, 100)
            await conn.close()

    run(main())


def test_on_connect_failure_discards_session():
    async def on_connect(s, meta):
        raise RuntimeError("no")

    async def main():
        async with serving(hooks=Hooks(on_connect=on_connect)) as (server, url):
            async with httpx.AsyncClient() as http:
                resp = await http.post(url + "/tunnel/connect", json={"protocol_version": 1})
                assert resp.status_code == 500
            assert server.sessions() == []

    run(main())


def test_eviction():
    reasons = []

    async def main():
        cfg = ServerConfig(poll_timeout=0.2, session_timeout=0.4, sweep_interval=0.1)
        async with serving(cfg, Hooks(on_disconnect=lambda s, r: reasons.append(r))) as (server, url):
            async with httpx.AsyncClient() as http:
                sid = (await http.post(url + "/tunnel/connect", json={"protocol_version": 1})).json()["session_id"]
                # A long poll keeps it alive past session_timeout.
                for _ in range(4):
                    assert (await http.post(f"{url}/tunnel/{sid}/poll")).status_code == 204
                assert server.get(sid) is not None
                await asyncio.sleep(0.7)
                assert server.get(sid) is None
                assert (await http.post(f"{url}/tunnel/{sid}/poll")).status_code == 404
        assert reasons == [DisconnectReason.EVICTED]

    run(main())


def test_application_close():
    async def main():
        cfg = ServerConfig(poll_timeout=5, session_timeout=10)
        async with serving(cfg) as (server, url):
            async with httpx.AsyncClient(timeout=10) as http:
                sid = (await http.post(url + "/tunnel/connect", json={"protocol_version": 1})).json()["session_id"]
                parked = asyncio.ensure_future(http.post(f"{url}/tunnel/{sid}/poll"))
                await asyncio.sleep(0.2)
                s = server.get(sid)
                assert s.poll_in_flight == 1
                assert not server.close_if_idle(s, DisconnectReason.SERVER_CLOSE)
                await s.close()
                assert (await parked).status_code == 410
                assert (await http.post(f"{url}/tunnel/{sid}/poll")).status_code == 410
                assert (await http.delete(f"{url}/tunnel/{sid}")).status_code == 200
                assert (await http.delete(f"{url}/tunnel/{sid}")).status_code == 404

    run(main())


def test_dropped_poll_keeps_downstream_bytes():
    async def main():
        cfg = ServerConfig(poll_timeout=5, session_timeout=10)
        async with serving(cfg) as (server, url):
            async with httpx.AsyncClient(timeout=10) as http:
                sid = (await http.post(url + "/tunnel/connect", json={"protocol_version": 1})).json()["session_id"]
            s = server.get(sid)
            async with httpx.AsyncClient(timeout=10) as doomed:
                parked = asyncio.ensure_future(doomed.post(f"{url}/tunnel/{sid}/poll"))
                await asyncio.sleep(0.2)
                parked.cancel()
            await asyncio.sleep(0.2)
            assert s.poll_in_flight == 0
            await s.write(b"after")
            async with httpx.AsyncClient(timeout=10) as http:
                resp = await http.post(f"{url}/tunnel/{sid}/poll")
                assert (resp.status_code, resp.content) == (200, b"after")

    run(main())


def test_oversized_upload_closes_session():
    reasons = []

    async def main():
        cfg = ServerConfig(max_send_bytes=100)
        async with serving(cfg, Hooks(on_disconnect=lambda s, r: reasons.append(r))) as (server, url):
            async with httpx.AsyncClient() as http:
                sid = (await http.post(url + "/tunnel/connect", json={"protocol_version": 1})).json()["session_id"]
                poll = f"{url}/tunnel/{sid}/poll"
                assert (await http.post(poll, content=b"x" * 100, headers={"X-Send-Only": "true"})).status_code == 200
                assert (await http.post(poll, content=b"x" * 101, headers={"X-Send-Only": "true"})).status_code == 413
                assert (await http.post(poll)).status_code == 404
        assert reasons == [DisconnectReason.PROTOCOL_VIOLATION]

    run(main())


def test_config_check():
    with pytest.raises(ValueError):
        Server(ServerConfig(poll_timeout=40))
    with pytest.raises(ValueError):
        Server(ServerConfig(poll_mode="stream", heartbeat_interval=30, stream_max_duration=45))
    with pytest.raises(ValueError):
        Server(ServerConfig(poll_mode="websocket"))


@pytest.mark.parametrize(
    "text,seconds",
    [("0", 0), ("200ms", 0.2), ("1.5s", 1.5), ("1m30s", 90), ("2h", 7200), ("10us", 1e-5), ("-1s", -1)],
)
def test_parse_duration(text, seconds):
    assert parse_duration(text) == pytest.approx(seconds)


@pytest.mark.parametrize("text", ["", "1", "s", "1x", "1s2", " 1s"])
def test_parse_duration_rejects(text):
    with pytest.raises(Exception):
        parse_duration(text)


RESUME_CONFIG = dict(poll_mode="stream", enable_websocket=True, enable_resume=True, resume_grace=10)


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_resumable_echo_with_client(name, options, transport):
    async def main():
        async with serving(ServerConfig(**RESUME_CONFIG), echo_hooks()) as (server, url):
            conn = await Connector(url, prefer_resume=True, **options).connect()
            assert conn.resumable and conn.transport == transport
            assert server.get(conn.session_id).resumable
            await echo_check(conn, 1 << 20, 10000)
            await conn.close()

    run(main())


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_resume_survives_kills(name, options, transport):
    async def main():
        async with serving(ServerConfig(**RESUME_CONFIG), echo_hooks()) as (_, url):
            await resume_survives_kills(url, options, transport)

    run(main())


@pytest.mark.parametrize("name,options,transport", RESUMABLE_CASES, ids=[c[0] for c in RESUMABLE_CASES])
def test_server_close_ends_resumable_conn(name, options, transport):
    async def main():
        async with serving(ServerConfig(**RESUME_CONFIG), echo_hooks()) as (server, url):
            conn = await Connector(url, prefer_resume=True, **options).connect()
            await echo_check(conn, 1000, 100)
            server.close_session(server.get(conn.session_id), DisconnectReason.SERVER_CLOSE)
            await asyncio.wait_for(conn.transport_failed.wait(), 15)
            assert await conn.read() == b""
            await conn.close()

    run(main())


def test_websocket_without_resume():
    async def main():
        async with serving(ServerConfig(enable_websocket=True), echo_hooks()) as (server, url):
            conn = await Connector(url, prefer_websocket=True).connect()
            assert conn.transport == "websocket" and not conn.resumable
            await echo_check(conn, 1 << 20, 10000)
            async with httpx.AsyncClient() as http:
                resp = await http.get(f"{url}/tunnel/{conn.session_id}/ws")
                assert resp.status_code == 409
                resp = await http.post(f"{url}/tunnel/{conn.session_id}/resume", json={"protocol_version": 1})
                assert resp.status_code == 409
            await conn.close()

    run(main())


def test_resume_handshake_errors():
    async def main():
        async with serving(ServerConfig(**RESUME_CONFIG)) as (server, url):
            async with httpx.AsyncClient() as http:
                body = {"protocol_version": 1, "prefer_resume": True, "batch_resume": True}
                sid = (await http.post(url + "/tunnel/connect", json=body)).json()["session_id"]
                resume = f"{url}/tunnel/{sid}/resume"
                assert (await http.post(resume, json={"protocol_version": 2})).status_code == 426
                assert (await http.post(resume, content=b'{"recv_offset":-1}')).status_code == 400
                assert (await http.post(f"{url}/tunnel/nope/resume", json={})).status_code == 404
                resp = await http.post(resume, json={"protocol_version": 1, "recv_offset": 0})
                assert resp.status_code == 200
                assert resp.json() == {"resumed": True, "recv_offset": 0}
                resp = await http.post(resume, json={"protocol_version": 1, "recv_offset": 5})
                assert resp.status_code == 409
                assert not server.get(sid).resumable

    run(main())


def test_detached_resumable_session_waits_out_its_grace():
    reasons = []

    async def main():
        cfg = ServerConfig(
            poll_timeout=0.2, session_timeout=0.4, sweep_interval=0.1, enable_resume=True, resume_grace=1.0
        )
        async with serving(cfg, Hooks(on_disconnect=lambda s, r: reasons.append(r))) as (server, url):
            async with httpx.AsyncClient() as http:
                body = {"protocol_version": 1, "prefer_resume": True, "batch_resume": True}
                sid = (await http.post(url + "/tunnel/connect", json=body)).json()["session_id"]
                s = server.get(sid)
                assert s.resumable and s.resume_deadline is not None
                await asyncio.sleep(0.6)
                assert server.get(sid) is s
                assert not server.close_if_idle(s, DisconnectReason.SERVER_CLOSE)
                await asyncio.sleep(0.8)
                assert server.get(sid) is None
        assert reasons == [DisconnectReason.EVICTED]

    run(main())


def test_on_poll_dropped():
    dropped = []

    async def main():
        cfg = ServerConfig(poll_timeout=5, session_timeout=10)
        async with serving(cfg, Hooks(on_poll_dropped=dropped.append)) as (server, url):
            async with httpx.AsyncClient(timeout=10) as http:
                sid = (await http.post(url + "/tunnel/connect", json={"protocol_version": 1})).json()["session_id"]
            async with httpx.AsyncClient(timeout=10) as doomed:
                parked = asyncio.ensure_future(doomed.post(f"{url}/tunnel/{sid}/poll"))
                await asyncio.sleep(0.2)
                parked.cancel()
            await asyncio.sleep(0.2)
            assert dropped == [server.get(sid)]

    run(main())


def test_resume_config_check():
    with pytest.raises(ValueError):
        Server(ServerConfig(enable_resume=True, resume_grace=301))
    with pytest.raises(ValueError):
        Server(ServerConfig(enable_resume=True, resume_grace=0))
