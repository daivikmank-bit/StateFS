"""Failure detection: missed heartbeats and integrity scans."""
import asyncio
import time

from . import recovery, rpc
from .model import NodeDown


class Monitor:
    def __init__(self, coord, timeout, scan_interval):
        self.c, self.timeout, self.scan_interval = coord, timeout, scan_interval
        self.detected = {}  # node or version -> wall-clock time its latest fault was noticed

    def down(self, name):
        if self.c.nodes[name]["state"] != "down":
            self.c.nodes[name]["state"] = "down"
            self.detected[name] = time.time()

    def corrupt(self, version):
        if version not in self.c.corrupt:
            self.c.corrupt.add(version)
            self.detected[version] = time.time()

    async def ask(self, name, method, timeout, **args):
        """Call a node, but give up as soon as its heartbeats stop: a frozen node never answers."""
        n = self.c.nodes[name]
        call = asyncio.ensure_future(rpc.acall(n["addr"], method, timeout=timeout, **args))
        try:
            while not call.done():
                if n["state"] == "down" or self.c.nodes[name] is not n:
                    raise NodeDown(f"{name} went down during {method}")
                await asyncio.wait([call], timeout=0.05)
            return call.result()
        finally:
            call.cancel()

    async def scan(self):
        """Compare every live version's bytes, and every recorded read, with the coordinator's hashes."""
        for name, n in list(self.c.nodes.items()):
            if n["state"] != "up":
                continue
            try:
                bad = await self.ask(name, "scan", 30, items=[i[:2] for i in self.c.held_by(name)])
            except NodeDown:
                if self.c.nodes[name] is n:
                    self.down(name)
                continue
            if self.c.nodes[name] is n:
                for v in bad:
                    self.corrupt(v)
        if recovery.bad_reads(self.c.db):
            self.c.audit_hit = True

    async def scan_forever(self):
        while True:
            await asyncio.sleep(self.scan_interval)
            async with self.c.lock:
                await self.scan()

    async def run(self):
        # Scans run beside the heartbeat check, never inside it: a scan can wait on a frozen node.
        scans = asyncio.create_task(self.scan_forever()) if self.scan_interval else None
        last = time.monotonic()
        while True:
            await asyncio.sleep(self.timeout / 10)
            now = time.monotonic()
            if now - last > self.timeout / 2:  # we stalled, so silence proves nothing
                for n in self.c.nodes.values():
                    n["seen"] = now
            last = now
            for name, n in self.c.nodes.items():
                if n["state"] != "down" and now - n["seen"] > self.timeout:
                    self.down(name)
            if scans and scans.done():
                scans.result()  # a scan that raised must not stop scanning silently
