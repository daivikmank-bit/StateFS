"""A node: holds object bytes in memory and answers coordinator commands."""
import argparse
import asyncio
import os

from . import rpc
from .checkpoint import RemoteStore, Store
from .model import Corrupt, NodeDown, StateFSError, digest


class Node:
    def __init__(self, name, coord, store, faults=False, heartbeat=0.2):
        self.name, self.coord, self.store = name, coord, Store(store) if store else RemoteStore(coord)
        self.faults, self.heartbeat = faults, heartbeat
        self.objects = {}
        self.incarnation = None

    def _bad(self, items):
        """Of [version, hash] pairs, those whose bytes are absent or do not match."""
        return [v for v, h in items if v not in self.objects or digest(self.objects[v]) != h]

    async def rpc_ping(self):
        return self.incarnation

    async def rpc_write(self, version, data, durable=False):
        self.objects[version] = data
        if durable:
            await asyncio.to_thread(self.store.put, data)
        return self.incarnation

    async def rpc_read(self, version, expect, verify):
        if version not in self.objects:
            raise Corrupt(f"{self.name} does not hold {version}")
        data = self.objects[version]
        if verify and digest(data) != expect:
            raise Corrupt(version)
        return data  # in audit mode the client hashes what it received, off the read path

    async def rpc_scan(self, items):
        return await asyncio.to_thread(self._bad, items)

    async def rpc_prepare(self, items):
        """items: [version, hash, policy]. Verify everything, then persist what needs bytes."""
        def work():
            bad = self._bad([i[:2] for i in items])
            if not bad:
                for v, h, policy in items:
                    if policy == "checkpoint" and self.store.put(self.objects[v]) != h:
                        bad.append(v)  # changed between the check and the write
            return bad
        return await asyncio.to_thread(work)

    async def rpc_load(self, items):
        for v, h in items:
            self.objects[v] = await asyncio.to_thread(self.store.get, h)
        return len(items)

    async def rpc_tamper(self, version, data):
        """Fault injection: change bytes behind the API's back."""
        if not self.faults:
            raise StateFSError("fault injection is disabled")
        self.objects[version] = data

    async def run(self, host, port, advertise=None):
        server = await rpc.serve(self, host, port)
        port = server.sockets[0].getsockname()[1]
        while self.incarnation is None:
            try:
                self.incarnation = await rpc.acall(self.coord, "register", name=self.name, host=advertise or host, port=port)
            except NodeDown:
                await asyncio.sleep(0.1)
        while True:
            await asyncio.sleep(self.heartbeat)
            try:
                if not await rpc.acall(self.coord, "heartbeat", name=self.name, incarnation=self.incarnation):
                    os._exit(3)  # fenced: we were declared dead, so our memory is stale
            except NodeDown:
                pass  # the coordinator is restarting


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--name", required=True)
    p.add_argument("--coord", required=True, help="host:port")
    p.add_argument("--store", help="checkpoint store folder; without it, blobs go through the coordinator")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--advertise", help="host name other machines use to reach this node, if not --host")
    p.add_argument("--faults", action="store_true", help="allow the fault injector to change memory")
    a = p.parse_args()
    host, port = a.coord.rsplit(":", 1)
    asyncio.run(Node(a.name, (host, int(port)), a.store, a.faults).run(a.host, a.port, a.advertise))


if __name__ == "__main__":
    main()
