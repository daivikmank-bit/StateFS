"""Failure detection: missed heartbeats and integrity scans."""
import asyncio
import time

from . import recovery, rpc
from .model import NodeDown


class Monitor:
    def __init__(self, coord, timeout, scan_interval):
        self.c, self.timeout, self.scan_interval = coord, timeout, scan_interval
        self.detected = {}  # node or version -> wall-clock time first noticed

    def down(self, name):
        if self.c.nodes[name]["state"] != "down":
            self.c.nodes[name]["state"] = "down"
            self.detected[name] = time.time()

    async def scan(self):
        """Compare every live version's bytes, and every recorded read, with the coordinator's hashes."""
        for name, n in list(self.c.nodes.items()):
            if n["state"] != "up":
                continue
            try:
                bad = await rpc.acall(n["addr"], "scan", timeout=30, items=[i[:2] for i in self.c.held_by(name)])
            except NodeDown:
                if self.c.nodes[name] is n:
                    self.down(name)
                continue
            if self.c.nodes[name] is n:
                for v in bad:
                    self.c.corrupt.add(v)
                    self.detected.setdefault(v, time.time())
        if recovery.bad_reads(self.c.db):
            self.c.audit_hit = True

    async def run(self):
        next_scan = time.monotonic() + self.scan_interval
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
            if self.scan_interval and now >= next_scan and not self.c.lock.locked():
                async with self.c.lock:
                    await self.scan()
                last = time.monotonic()
                next_scan = last + self.scan_interval
