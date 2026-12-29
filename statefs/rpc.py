"""Length-prefixed msgpack over TCP: asyncio server, async and blocking callers."""
import asyncio
import socket
import struct
import threading
import traceback

import msgpack

from .model import ERRORS, NodeDown, StateFSError

MAX_FRAME = 1 << 30


def _pack(obj):
    body = msgpack.packb(obj, use_bin_type=True)
    return struct.pack(">I", len(body)) + body


def _size(header):
    (n,) = struct.unpack(">I", header)
    if n > MAX_FRAME:
        raise StateFSError(f"frame too large: {n}")
    return n


def _result(reply):
    if "err" in reply:
        raise ERRORS.get(reply["err"], StateFSError)(reply["msg"])
    return reply["ok"]


async def serve(handler, host, port):
    """Expose every `rpc_<name>` coroutine of `handler`."""
    async def on_connect(reader, writer):
        try:
            while True:
                req = msgpack.unpackb(await reader.readexactly(_size(await reader.readexactly(4))), raw=False)
                try:
                    reply = {"ok": await getattr(handler, "rpc_" + req["m"])(**req["a"])}
                except StateFSError as e:
                    reply = {"err": type(e).__name__, "msg": str(e)}
                except Exception as e:
                    traceback.print_exc()
                    reply = {"err": "StateFSError", "msg": f"{type(e).__name__}: {e}"}
                writer.write(_pack(reply))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
    return await asyncio.start_server(on_connect, host, port)


async def acall(addr, method, timeout=5.0, **args):
    async def go():
        reader, writer = await asyncio.open_connection(*addr)
        try:
            writer.write(_pack({"m": method, "a": args}))
            await writer.drain()
            return msgpack.unpackb(await reader.readexactly(_size(await reader.readexactly(4))), raw=False)
        finally:
            writer.close()
    try:
        reply = await asyncio.wait_for(go(), timeout)
    except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError) as e:
        raise NodeDown(f"{method} to {addr}: {e!r}") from e
    return _result(reply)


_open = threading.local()  # each thread keeps one connection per address


def close_all():
    """Close this thread's connections."""
    for sock in vars(_open).setdefault("socks", {}).values():
        sock.close()
    _open.socks.clear()


def _recv(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(min(n - len(buf), 1 << 20))
        if not chunk:
            raise ConnectionError("closed early")
        buf += chunk
    return bytes(buf)


def call(addr, method, timeout=5.0, **args):
    """Blocking call. Never resends: after a failure the caller cannot know if it ran."""
    addr, socks = tuple(addr), vars(_open).setdefault("socks", {})
    try:
        if addr not in socks:
            socks[addr] = socket.create_connection(addr, timeout=timeout)
        sock = socks[addr]
        sock.settimeout(timeout)
        sock.sendall(_pack({"m": method, "a": args}))
        reply = msgpack.unpackb(_recv(sock, _size(_recv(sock, 4))), raw=False)
    except BaseException as e:
        if addr in socks:
            socks.pop(addr).close()  # a late reply must not answer the next call
        if isinstance(e, OSError):
            raise NodeDown(f"{method} to {addr}: {e!r}") from e
        raise
    return _result(reply)
