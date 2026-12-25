"""python -m pollmux.testserver: this server packaged for black-box tests.

Takes pollmux-testserver's flags (the Go reference's), prints one line,
"LISTEN http://host:port", once it accepts connections, and serves until
killed. -mode:

  raw         echo every byte of the session back; with -close-on, a read
              that contains the marker closes the session instead
  yamux-echo  run a yamux server session and echo every stream
  yamux-open  run a yamux client session, open one stream, write -greeting
              on it, then echo it

-websocket and -resume are refused: this server offers neither.
"""

from __future__ import annotations

import argparse
import asyncio
import hmac
import logging
import os
import re
import signal
import sys
from typing import Any, Awaitable, Callable

from aiohttp import web

from .protocol import POLL_MODE_BATCH, POLL_MODE_STREAM
from .server import Hooks, Server, ServerConfig, ServerSession, StatusError
from .yamux import Stream, client_session, server_session

_UNITS = {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "μs": 1e-6, "ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0}
_DURATION_PART = re.compile(r"(\d+\.?\d*|\.\d+)(ns|us|µs|μs|ms|s|m|h)")


def parse_duration(text: str) -> float:
    """Parse a Go time.Duration string ("1.5s", "1m30s", "200ms", "0") into seconds."""
    s = text
    sign = 1.0
    if s and s[0] in "+-":
        sign = -1.0 if s[0] == "-" else 1.0
        s = s[1:]
    if s == "0":
        return 0.0
    total, pos = 0.0, 0
    for m in _DURATION_PART.finditer(s):
        if m.start() != pos:
            break
        total += float(m.group(1)) * _UNITS[m.group(2)]
        pos = m.end()
    if not s or pos != len(s):
        raise argparse.ArgumentTypeError(f"invalid duration {text!r}")
    return sign * total


def _parse_bool(text: str) -> bool:
    v = text.lower()
    if v in ("1", "t", "true"):
        return True
    if v in ("0", "f", "false"):
        return False
    raise argparse.ArgumentTypeError(f"invalid boolean {text!r}")


def _args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m pollmux.testserver", allow_abbrev=False)

    def opt(name: str, **kw: Any) -> None:
        p.add_argument(f"-{name}", f"--{name}", dest=name.replace("-", "_"), **kw)

    def flag(name: str, help: str) -> None:
        opt(name, nargs="?", const=True, default=False, type=_parse_bool, help=help)

    opt("listen", default="127.0.0.1:0", help="address to listen on")
    opt("prefix", default="/tunnel", help="path prefix of the endpoints")
    opt("mode", default="yamux-echo", choices=("raw", "yamux-echo", "yamux-open"))
    opt("greeting", default="hello\n", help="first bytes written on the stream opened by -mode yamux-open")
    opt("close-on", default="", help="-mode raw: close the session when the upstream bytes contain this marker")
    opt("poll-mode", default=POLL_MODE_BATCH, choices=(POLL_MODE_BATCH, POLL_MODE_STREAM))
    flag("websocket", "offer WebSocket transport (refused)")
    flag("resume", "offer resumable sessions (refused)")
    opt("token", default="", help="require Authorization: Bearer <token> on connect (default $POLLMUX_TOKEN)")
    for name in ("poll-timeout", "session-timeout", "heartbeat", "stream-max-duration", "resume-grace"):
        opt(name, type=parse_duration, default=0.0, help="duration (0: default)")
    opt("poll-buffer", type=int, default=0, help="poll buffer bytes (0: default)")
    opt("max-send", type=int, default=0, help="max request body bytes (0: default)")
    flag("v", "log diagnostics to stderr")
    return p.parse_args(argv)


def _config(a: argparse.Namespace) -> ServerConfig:
    cfg = ServerConfig(poll_mode=a.poll_mode)
    for attr, value in (
        ("poll_timeout", a.poll_timeout),
        ("session_timeout", a.session_timeout),
        ("heartbeat_interval", a.heartbeat),
        ("stream_max_duration", a.stream_max_duration),
        ("poll_buffer_bytes", a.poll_buffer),
        ("max_send_bytes", a.max_send),
    ):
        if value > 0:
            setattr(cfg, attr, value)
    return cfg


async def _echo(st: Stream) -> None:
    try:
        while data := await st.read():
            await st.write(data)
    except Exception:
        pass
    finally:
        await st.close()


def _session_server(mode: str, greeting: str, close_on: str) -> Callable[[ServerSession], Awaitable[None]]:
    marker = close_on.encode()

    async def raw(s: ServerSession) -> None:
        try:
            while data := await s.read():
                if marker and marker in data:
                    return
                await s.write(data)
        except BrokenPipeError:
            pass
        finally:
            await s.close()

    async def yamux_echo(s: ServerSession) -> None:
        sess = server_session(s)
        tasks: set[asyncio.Task] = set()
        try:
            while True:
                st = await sess.accept_stream()
                t = asyncio.create_task(_echo(st))
                tasks.add(t)
                t.add_done_callback(tasks.discard)
        except Exception:
            pass
        finally:
            await sess.close()
            await s.close()

    async def yamux_open(s: ServerSession) -> None:
        sess = client_session(s)
        try:
            st = await sess.open_stream()
            await st.write(greeting.encode())
            await _echo(st)
            await sess.wait_closed()
        except Exception:
            pass
        finally:
            await sess.close()
            await s.close()

    return {"raw": raw, "yamux-echo": yamux_echo, "yamux-open": yamux_open}[mode]


def _split_listen(addr: str) -> tuple[str, int]:
    host, _, port = addr.rpartition(":")
    return host.strip("[]") or "0.0.0.0", int(port)


async def _serve(a: argparse.Namespace) -> None:
    serve = _session_server(a.mode, a.greeting, a.close_on)
    tasks: set[asyncio.Task] = set()

    async def on_connect(s: ServerSession, _meta: dict[str, str]) -> None:
        t = asyncio.create_task(serve(s))
        tasks.add(t)
        t.add_done_callback(tasks.discard)

    hooks = Hooks(on_connect=on_connect)
    token = a.token or os.environ.get("POLLMUX_TOKEN", "")
    if token:
        want = f"Bearer {token}".encode()

        async def authenticate(request: web.Request, _req: dict[str, Any]) -> None:
            if not hmac.compare_digest(request.headers.get("Authorization", "").encode(), want):
                raise StatusError(401, "bad token")

        hooks.authenticate = authenticate

    server = Server(_config(a), hooks)
    app = web.Application()
    server.add_routes(app, a.prefix)
    runner = web.AppRunner(app, handler_cancellation=True, access_log=None)
    await runner.setup()
    host, port = _split_listen(a.listen)
    site = web.TCPSite(runner, host, port)
    await site.start()
    sock = site._server.sockets[0]  # type: ignore[union-attr]
    bound_host, bound_port = sock.getsockname()[:2]
    if ":" in bound_host:
        bound_host = f"[{bound_host}]"
    print(f"LISTEN http://{bound_host}:{bound_port}", flush=True)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    await runner.cleanup()


def main(argv: list[str] | None = None) -> int:
    a = _args(argv)
    if a.websocket or a.resume:
        print("pollmux.testserver: -websocket and -resume are not offered by this server", file=sys.stderr)
        return 2
    if a.v:
        logging.basicConfig(level=logging.DEBUG, stream=sys.stderr)
    try:
        _config(a).check()
    except ValueError as e:
        print(f"pollmux.testserver: {e}", file=sys.stderr)
        return 2
    asyncio.run(_serve(a))
    return 0


if __name__ == "__main__":
    sys.exit(main())
