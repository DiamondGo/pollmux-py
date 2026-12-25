# pollmux-py

Python implementation of the [pollmux wire protocol](https://github.com/DiamondGo/pollmux-spec):
an asyncio client for a reliable byte stream over HTTP, and a yamux session
compatible with the Go reference implementation,
[pollmux](https://github.com/DiamondGo/pollmux).

Status: in development; pre-release.

## Conformance

| Level ([PROTOCOL.md §18](https://github.com/DiamondGo/pollmux-spec/blob/main/PROTOCOL.md#18-conformance-levels)) | |
|---|---|
| L0: connect, batch upload and download, DELETE | yes |
| L1: streamed download | yes (`prefer_stream=True`) |
| L2: streamed upload and probe | no |
| L3: WebSocket | no |
| L4: resumable sessions | no |

Levels not implemented are simply not requested, and every pollmux server
falls back to them, so this client works with any server, including one
configured for stream, WebSocket or resume.

yamux: both opening and accepting streams, per
[YAMUX_PROFILE.md](https://github.com/DiamondGo/pollmux-spec/blob/main/YAMUX_PROFILE.md).
The implementation never sends Pings and uses the fixed 256 KiB window.

There is no server.

## Usage

Requires Python 3.10 or later and [httpx](https://www.python-httpx.org/).

```sh
pip install git+https://github.com/DiamondGo/pollmux-py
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

## Specification and tests

[spec/SPEC_VERSION](spec/SPEC_VERSION) pins the pollmux-spec revision this
implements; [spec/vectors/](spec/vectors/) is a copy of its vectors,
refreshed with `scripts/sync-spec.sh` (CI checks it is current).

```sh
pip install -e '.[test]'
pytest                                       # vectors and yamux scenarios
POLLMUX_SRC=../pollmux pytest                # plus interop with the Go server
```

The interop tests run the Go reference server, `pollmux-testserver`, built
from a pollmux checkout (`POLLMUX_SRC`) or given as a binary
(`POLLMUX_TESTSERVER`).

## License

[MITNC-1.0](LICENSE).
