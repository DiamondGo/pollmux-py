# pollmux-py

Python implementation of the [pollmux wire protocol](https://github.com/DiamondGo/pollmux-spec):
an asyncio client and server for a reliable byte stream over HTTP, and a
yamux session compatible with the Go reference implementation,
[pollmux](https://github.com/DiamondGo/pollmux).

Status: 0.1.0, the first release; the API may still change before 1.0.

## Conformance

| Level ([PROTOCOL.md §18](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#18-conformance-levels)) | Client | Server |
|---|---|---|
| L0: connect, batch upload and download, DELETE | yes | yes |
| L1: streamed download | yes (`prefer_stream=True`) | yes (`poll_mode="stream"`) |
| L2: streamed upload and probe | no | yes (`poll_mode="stream"`) |
| L3: WebSocket | no | no |
| L4: resumable sessions | no | no |

Levels not implemented are simply not requested (client) or not offered
(server), and every peer falls back, so both ends work with any other
implementation, including a server configured for WebSocket or resume.

yamux: both opening and accepting streams, per
[YAMUX_PROFILE.md](https://github.com/DiamondGo/pollmux-spec/blob/main/YAMUX_PROFILE.md).
The implementation never sends Pings and uses the fixed 256 KiB window.

## Usage

Requires Python 3.10 or later and [httpx](https://www.python-httpx.org/).

```sh
pip install git+https://github.com/DiamondGo/pollmux-py@v0.1.0
```

```python
import asyncio
from pollmux import Connector, client_session

async def main():
    conn = await Connector("https://broker.example.com", meta={"role": "consumer"},
                           prefer_stream=True).connect()
    sess = client_session(conn)          # this end opens streams
    st = await sess.open_stream()
    await st.write(b"hello")
    await st.close()                     # half-close; keep reading
    print(await st.read())
    await sess.close()                   # closes conn, which DELETEs the session

asyncio.run(main())
```

Use `server_session(conn)` and `await sess.accept_stream()` on the end that
accepts streams. `conn.transport_failed` is set when the session ended for
any reason other than closing it yourself; callers that reconnect should
back off in that case ([PROTOCOL.md §19](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#19-non-wire-recommended-client-behaviour)).

### Server

The server runs on [aiohttp](https://docs.aiohttp.org/)
(`pip install 'pollmux[server] @ git+https://github.com/DiamondGo/pollmux-py@v0.1.0'`).
Each session is a byte stream, the same `read`/`write`/`close` shape as a
client `Conn`, so yamux runs on it the same way:

```python
import asyncio
from aiohttp import web
from pollmux import server_session
from pollmux.server import Hooks, Server, ServerConfig

async def serve(sess):                   # this end accepts streams
    while True:
        st = await sess.accept_stream()
        await st.write(await st.read())
        await st.close()

async def on_connect(s, meta):           # runs before the connect response
    asyncio.create_task(serve(server_session(s)))

server = Server(ServerConfig(poll_mode="stream"), Hooks(on_connect=on_connect))
app = web.Application()
server.add_routes(app, "/tunnel")        # also starts and stops the sweeper
web.run_app(app, handler_cancellation=True)
```

Run it with `handler_cancellation=True`: a poll whose connection drops is
then cancelled at once rather than taking downstream bytes it cannot
deliver. `Hooks` also has `authenticate`, `on_poll` and `on_disconnect`;
`Server.close_session` and `close_if_idle` end sessions from the
application.

`python -m pollmux.testserver` packages the server for black-box tests with
the flags of the Go reference's `pollmux-testserver`.

## Specification and tests

[spec/SPEC_VERSION](spec/SPEC_VERSION) pins the pollmux-spec revision this
implements; [spec/vectors/](spec/vectors/) is a copy of its vectors,
refreshed with `scripts/sync-spec.sh` (CI checks it is current).

```sh
pip install -e '.[test]'
pytest                                       # vectors, yamux scenarios, server
POLLMUX_SRC=../pollmux pytest                # plus interop with the Go server

# the Go conformance suite and Go client against this server
cd ../pollmux && POLLMUX_CONFORMANCE_SERVER="python -m pollmux.testserver" \
    go test -run 'Conformance|External' .
```

The interop tests run the Go reference server, `pollmux-testserver`, built
from a pollmux checkout (`POLLMUX_SRC`) or given as a binary
(`POLLMUX_TESTSERVER`).

## License

[MITNC-1.0](LICENSE).
