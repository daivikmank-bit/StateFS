"""Coordinator: versions, dependencies, membership, checkpoints, recovery.

All database work happens between awaits on one event loop, so each handler's
read-modify-write is atomic with respect to the others."""
import argparse
import asyncio
import json
import os
import sqlite3
import time

import msgpack

from . import recovery, rpc
from .checkpoint import Store
from .model import (EFFECTS, SCHEMA, NeedsReview, NodeDown, Recovering, StateFSError, place, version_id)
from .monitor import Monitor

CRASH_AT = os.environ.get("STATEFS_CRASH_AT")


def crash_point(name):
    if CRASH_AT == name:
        os._exit(9)


class Coordinator:
    def __init__(self, db_path, store, scan_interval=0.0, timeout=1.0, observed=True, rollback="selective"):
        self.db = sqlite3.connect(db_path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)
        self.store = Store(store)
        self.observed = observed  # False = baseline B5
        self.rollback = rollback  # anything but "selective" is a baseline: see recovery.widen
        self.lock = asyncio.Lock()  # one checkpoint or recovery at a time
        self.corrupt, self.lost, self.revoked = set(), set(), set()  # faults not yet handled
        self.audit_hit = False
        self.snapshot = None  # the task of the latest pause-free checkpoint
        self.supplied = set()  # only the baselines need this, so it is not kept across a restart
        # name -> dict(addr, incarnation, seen, state = up | down | empty)
        self.nodes = {r["name"]: dict(addr=(r["host"], r["port"]), incarnation=r["incarnation"],
                                      seen=time.monotonic(), state="up")
                      for r in self.db.execute("SELECT * FROM node")}
        self.monitor = Monitor(self, timeout, scan_interval)
        self._adopt_manifests()

    # ---- small helpers -------------------------------------------------

    def tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        return self.db  # `with` commits, or rolls back on an exception

    def one(self, sql, *args):
        return self.db.execute(sql, args).fetchone()

    def bump_epoch(self):
        self.db.execute("INSERT INTO meta VALUES('epoch',1) ON CONFLICT(key) DO UPDATE SET value=value+1")
        return self.one("SELECT value FROM meta WHERE key='epoch'")[0]

    def epoch(self):
        r = self.one("SELECT value FROM meta WHERE key='epoch'")
        return r[0] if r else 0

    def _adopt_manifests(self):
        """A crash after the rename but before the database row: the checkpoint counts."""
        known = {r[0] for r in self.db.execute("SELECT id FROM checkpoint")}
        for i in self.store.manifest_ids():
            if i not in known:
                self.db.execute("INSERT INTO checkpoint VALUES(?,?,?)", (i, self.store.read_manifest(i)[1], time.time()))

    def _manifests(self):
        """Version ids in each checkpoint, newest first."""
        for i in reversed(self.store.manifest_ids()):
            yield {v["id"] for v in self.store.read_manifest(i)[0]["versions"]}

    def held_by(self, node, status="live"):
        return [list(r) for r in self.db.execute(
            "SELECT id, hash, policy FROM version WHERE node=? AND status=?", (node, status))]

    def faults_pending(self):
        return bool(self.corrupt or self.lost or self.revoked or self.audit_hit
                    or any(n["state"] != "up" for n in self.nodes.values()))

    # ---- membership ----------------------------------------------------

    async def rpc_register(self, name, host, port):
        """A registering process always has empty memory, so any earlier one is gone."""
        if self.nodes.get(name, {}).get("state") == "up":
            self.monitor.detected[name] = time.time()  # restarted before its heartbeats were missed
        epoch = self.bump_epoch()
        self.db.execute("INSERT OR REPLACE INTO node VALUES(?,?,?,?)", (name, host, port, epoch))
        state = "empty" if self.one("SELECT 1 FROM version WHERE node=? AND status='live'", name) else "up"
        self.nodes[name] = dict(addr=(host, port), incarnation=epoch, seen=time.monotonic(), state=state)
        return epoch

    async def rpc_heartbeat(self, name, incarnation):
        n = self.nodes.get(name)
        if not n or n["incarnation"] != incarnation or n["state"] == "down":
            return False  # fenced
        n["seen"] = time.monotonic()
        return True

    async def rpc_status(self):
        return {"nodes": {k: v["state"] for k, v in self.nodes.items()}, "pending": self.faults_pending(),
                "detected": self.monitor.detected}

    # ---- steps ---------------------------------------------------------

    async def rpc_new_client(self):
        """Close steps a previous client left open."""
        with self.tx() as db:
            for sid, effect in db.execute("SELECT id, effect FROM step WHERE status='running'").fetchall():
                self._close(sid, effect)

    def _close(self, sid, effect):
        """An external step that did not commit may still have acted, so it is never retried."""
        redo = self.one("SELECT 1 FROM version WHERE step=?", sid)
        status = "needs_review" if effect == "external" else "replay" if redo else "aborted"
        self.db.execute("UPDATE step SET status=? WHERE id=?", (status, sid))

    async def rpc_begin(self, name, args, effect, step=None):
        async with self.lock:  # waits out a checkpoint
            if effect not in EFFECTS:
                raise StateFSError(f"unknown effect {effect!r}")
            if self.faults_pending() or (step is None and self.one("SELECT 1 FROM step WHERE status='replay'")):
                raise Recovering("recovery has not finished")
            if step is None:
                # Doubles as the "about to run" record for external steps.
                step = self.db.execute("INSERT INTO step(name,args,effect,attempt,status) VALUES(?,?,?,1,'running')",
                                       (name, args, effect)).lastrowid
            elif not self.db.execute("""UPDATE step SET attempt=attempt+1, status='running'
                                        WHERE id=? AND status IN ('replay','aborted')""", (step,)).rowcount:
                raise StateFSError(f"step {step} is not open for a re-run")
            return [step, self.one("SELECT attempt FROM step WHERE id=?", step)[0]]

    async def rpc_abort(self, step):
        self._close(step, self.one("SELECT effect FROM step WHERE id=?", step)[0])

    async def rpc_resolve(self, object, step):
        """The version `step` should read: the newest from an earlier step.

        Never falls back past a newer version that was undone: that would be silently stale."""
        rows = self.db.execute("""SELECT * FROM version WHERE object=? AND step=(
            SELECT MAX(step) FROM version WHERE object=? AND step<?)""", (object, object, step)).fetchall()
        if not rows:
            raise StateFSError(f"no such object: {object}")
        for r in rows:
            if r["status"] == "live":
                if self.nodes[r["node"]]["state"] != "up":
                    raise Recovering(r["id"])
                return [r["id"], r["hash"], r["node"], self.nodes[r["node"]]["addr"]]
        status = self.one("SELECT status FROM step WHERE id=?", rows[0]["step"])[0]
        raise (NeedsReview if status in ("needs_review", "blocked") else Recovering)(rows[0]["id"])

    async def rpc_where(self, object):
        n = self.nodes.get(place(object))
        if not n:
            raise NodeDown(f"node {place(object)} has not registered")
        return [place(object), n["addr"]]

    async def rpc_commit(self, step, reads, outputs):
        """reads: [parent, dep_type, observed_hash, start, end]
        outputs: [object, kind, policy, hash, size, node, incarnation]

        Returns {object: version id} for rebuilt outputs whose bytes must be written under the old id."""
        attempt, status = self.one("SELECT attempt, status FROM step WHERE id=?", step)
        if status != "running":
            raise Recovering(f"step {step} is {status}")
        for parent, *_ in reads:
            if self.one("SELECT status FROM version WHERE id=?", parent)[0] != "live":
                raise Recovering(f"input {parent} was undone while the step ran")
        for *_, node, incarnation in outputs:
            if self.nodes[node]["incarnation"] != incarnation or self.nodes[node]["state"] != "up":
                raise Recovering(f"{node} was replaced after the write")
        absent = recovery.unresolved(self.db, step) - {o[0] for o in outputs}
        if absent:
            raise StateFSError(f"re-run of step {step} did not produce {sorted(absent)}")
        rewrite, changed = {}, []
        with self.tx() as db:
            for obj, kind, policy, h, size, node, _ in outputs:
                old = self.one("SELECT id, hash, status FROM version WHERE object=? AND step=? "
                               "AND status IN ('live','missing')", obj, step)
                if old and old["status"] == "live":
                    continue  # only undone outputs are republished
                if old and old["hash"] == h:
                    db.execute("UPDATE version SET status='live' WHERE id=?", (old["id"],))
                    rewrite[obj] = old["id"]
                    continue
                if old:
                    changed.append(old["id"])  # rebuilt differently: its readers are affected
                vid = version_id(obj, step, attempt)
                db.execute("INSERT INTO version VALUES(?,?,?,?,?,?,?,?,?,'live')",
                           (vid, obj, kind, node, h, size, step, attempt, policy))
                db.executemany("INSERT OR IGNORE INTO dep VALUES(?,?,?,?,?,?)",
                               [(vid, p, t, seen, a, b) for p, t, seen, a, b in reads])
            db.execute("UPDATE step SET status='done' WHERE id=?", (step,))
        self.lost.update(changed)
        return rewrite

    # ---- checkpoint ----------------------------------------------------

    async def rpc_checkpoint(self, drain=5.0):
        async with self.lock:
            deadline = time.monotonic() + drain
            while self.one("SELECT 1 FROM step WHERE status='running'"):  # new steps wait on the lock
                if time.monotonic() > deadline:
                    raise StateFSError("checkpoint aborted: a step is still running")
                await asyncio.sleep(0.02)
            if self.snapshot:
                await asyncio.wait([self.snapshot])
            return await self._persist(self._cut())

    def _cut(self):
        """One instant of the database. It is a consistent cut on its own: versions never change, and a
        step's reads and outputs are recorded together, so every listed version has its parents (I3)."""
        # Good bytes computed from bad input pass a hash check, so look at reads too.
        self.audit_hit |= bool(recovery.bad_reads(self.db))
        if self.faults_pending() or self.one("SELECT 1 FROM step WHERE status='replay'"):
            raise Recovering("checkpoint aborted: a fault is pending")
        recovery.check_closed(self.db)
        return {"id": (self.one("SELECT MAX(id) FROM checkpoint")[0] or 0) + 1, "epoch": self.epoch(),
                "entries": [dict(r) for r in self.db.execute(
                    "SELECT id, hash, node, policy, size FROM version WHERE status='live' ORDER BY step, id")],
                "items": {n: self.held_by(n) for n in self.nodes}}

    async def _persist(self, cut):
        """PREPARE on every node, then commit the manifest."""
        crash_point("before_prepare")
        replies = await asyncio.gather(*(self.monitor.ask(n, "prepare", 30, items=items)
                                         for n, items in cut["items"].items()), return_exceptions=True)
        for n, r in zip(cut["items"], replies):
            if isinstance(r, NodeDown):
                self.monitor.down(n)
            elif isinstance(r, Exception):
                raise r
            else:
                for v in r:
                    self.monitor.corrupt(v)
        # A recovery since the cut may have undone versions in it, and always changes the epoch.
        if self.faults_pending() or self.epoch() != cut["epoch"]:
            raise Recovering("checkpoint aborted: a fault was found during PREPARE")
        crash_point("after_prepare")
        h = self.store.write_manifest(cut["id"], cut["entries"], lambda: crash_point("before_rename"))
        crash_point("after_rename")
        self.db.execute("INSERT INTO checkpoint VALUES(?,?,?)", (cut["id"], h, time.time()))
        crash_point("after_commit")
        return cut["id"]

    async def rpc_snapshot(self):
        """A checkpoint that does not stop the application: only the cut excludes other work."""
        async with self.lock:
            if self.snapshot and not self.snapshot.done():
                raise StateFSError("a snapshot is already running")
            self.snapshot = asyncio.create_task(self._persist(self._cut()))
            self.snapshot.add_done_callback(lambda task: task.exception())  # reported by snapshot_result

    async def rpc_snapshot_result(self):
        if not self.snapshot:
            raise Recovering("no snapshot is running")  # the coordinator restarted
        return await asyncio.shield(self.snapshot)

    # ---- checkpoint store for nodes that cannot reach its folder --------

    async def rpc_blob_has(self, h):
        return self.store.has(h)

    async def rpc_blob_put(self, data):
        return await asyncio.to_thread(self.store.put, data)

    async def rpc_blob_get(self, h):
        return await asyncio.to_thread(self.store.get, h)

    async def rpc_checkpoints(self):
        return [r[0] for r in self.db.execute("SELECT id FROM checkpoint ORDER BY id")]

    # ---- recovery ------------------------------------------------------

    async def rpc_scan(self):
        """Integrity scan now. Returns whether anything is wrong."""
        await self.monitor.scan()
        return self.faults_pending()

    async def rpc_revoke(self, version):
        r = self.one("SELECT status FROM version WHERE id=?", version)
        if not r or r[0] != "live":
            raise StateFSError(f"{version} is not live")
        self.revoked.add(version)

    async def rpc_supply(self, version, hash, size, node, incarnation):
        """Record a person's replacement for a value in review. The bytes are already durable."""
        r = self.one("SELECT * FROM version WHERE id=?", version)
        if not r or r["object"] not in recovery.unresolved(self.db, r["step"]):
            raise StateFSError(f"{version} is not waiting for a value")
        if self.nodes[node]["incarnation"] != incarnation or not self.store.has(hash):
            raise Recovering("the replacement was not stored")
        with self.tx() as db:
            db.execute("UPDATE step SET attempt=attempt+1 WHERE id=?", (r["step"],))
            attempt = self.one("SELECT attempt FROM step WHERE id=?", r["step"])[0]
            vid = version_id(r["object"], r["step"], attempt)
            db.execute("INSERT INTO version VALUES(?,?,?,?,?,?,?,?,'checkpoint','live')",
                       (vid, r["object"], r["kind"], node, hash, size, r["step"], attempt))
        self.supplied.add(vid)
        self.corrupt.add(vid)  # the node lacks these bytes: recovery loads them from the store

    async def rpc_heal(self, suspect=None, check=False):
        """Undo and restore; return the steps the client must re-run. An empty list means verified.

        suspect: a node the client could not reach. check: the client met bad bytes, so scan first."""
        async with self.lock:
            if check:
                await self.monitor.scan()
            if suspect and self.nodes[suspect]["state"] == "up":
                try:
                    await rpc.acall(self.nodes[suspect]["addr"], "ping", timeout=1)
                except NodeDown:
                    self.monitor.down(suspect)
            for _ in range(20):
                if self.faults_pending():
                    await self._recover()
                with self.tx() as db:
                    order = recovery.plan(db)
                if order:
                    marks = ",".join("?" * len(order))
                    return [[r["id"], r["name"], r["args"], r["effect"]] for r in
                            self.db.execute(f"SELECT * FROM step WHERE id IN ({marks}) ORDER BY id", order)]
                await self.monitor.scan()  # VERIFY (I4)
                if not self.faults_pending():
                    recovery.check_closed(self.db)
                    return []
            raise StateFSError("recovery did not converge")

    async def _recover(self):
        # FREEZE: `begin` refuses new steps while faults_pending() or a replay is open.
        # SCOPE + MARK: no awaits, so no commit can slip in between.
        epoch, start = self.bump_epoch(), time.time()
        gone = [n for n, s in self.nodes.items() if s["state"] != "up"]
        corrupt, lost, revoked = self.corrupt, self.lost, self.revoked
        self.corrupt, self.lost, self.revoked, self.audit_hit = set(), set(), set(), False
        bad = recovery.bad_reads(self.db)
        at_risk = set(corrupt)
        for n in gone:
            at_risk |= {v for v, _, _ in self.held_by(n)}
        missing, restore = set(), []
        for v in at_risk:
            r = self.one("SELECT hash, policy, status FROM version WHERE id=?", v)
            if r["status"] != "live":
                continue
            if self.store.has(r["hash"]):
                restore.append(v)
            elif r["policy"] == "recompute":
                missing.add(v)
            else:
                lost.add(v)
        if not self.observed:
            for v in corrupt:
                bad |= {r[0] for r in self.db.execute("SELECT child FROM dep WHERE parent=?", (v,))}
        with self.tx() as db:
            before = len(recovery.alive(db))
            wide, rebuild = recovery.widen(db, self.rollback, bad, lost, revoked, missing, self._manifests, self.supplied)
            dead = recovery.mark(db, bad, lost | wide, revoked, missing | rebuild)
            db.execute("INSERT INTO recovery VALUES(?,?)", (epoch, json.dumps({
                "start": start, "nodes": gone, "corrupt": sorted(corrupt), "bad_reads": sorted(bad),
                "lost": sorted(lost), "revoked": sorted(revoked), "missing": sorted(missing),
                "dead": sorted(dead), "alive_before": before,
                "detected": {k: self.monitor.detected[k] for k in [*gone, *corrupt] if k in self.monitor.detected}})))
        # RESTORE
        try:
            for n in gone:
                await self._refill(n)
            for v in restore:
                r = self.one("SELECT hash, node, status FROM version WHERE id=?", v)
                if r["status"] == "live" and r["node"] not in gone:
                    await self.monitor.ask(r["node"], "load", 30, items=[[v, r["hash"]]])
        except NodeDown:
            pass  # died again; the monitor or the VERIFY scan will report it
        # Anything still wrong is found again by VERIFY.

    async def _refill(self, name, wait=30.0):
        """Wait for a replacement process, then load its surviving versions."""
        deadline = time.monotonic() + wait
        while self.nodes[name]["state"] == "down":
            if time.monotonic() > deadline:
                raise StateFSError(f"no replacement for node {name}")
            await asyncio.sleep(0.02)
        n = self.nodes[name]
        await self.monitor.ask(name, "load", 60, items=[i[:2] for i in self.held_by(name)])
        if self.nodes[name] is n:
            n["state"] = "up"

    async def rpc_dump(self):
        """Whole graph, for tests, reports and the demo page."""
        q = lambda sql: [dict(r) for r in self.db.execute(sql)]
        return {"steps": [{**s, "args": msgpack.unpackb(s["args"])} for s in q("SELECT * FROM step ORDER BY id")],
                "versions": q("SELECT * FROM version ORDER BY step, attempt, id"),
                "deps": q("SELECT * FROM dep"),
                "recoveries": [{"epoch": r["epoch"], **json.loads(r["report"])}
                               for r in q("SELECT * FROM recovery ORDER BY epoch")]}


async def run(a):
    c = Coordinator(a.db, a.store, a.scan_interval, a.timeout, not a.no_observed_hash, a.rollback)
    server = await rpc.serve(c, a.host, a.port)
    print(server.sockets[0].getsockname()[1], flush=True)
    await c.monitor.run()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", required=True)
    p.add_argument("--store", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--timeout", type=float, default=1.0, help="seconds without a heartbeat before a node is dead")
    p.add_argument("--scan-interval", type=float, default=0.0, help="seconds between integrity scans; 0 = on request")
    p.add_argument("--no-observed-hash", action="store_true", help="baseline B5")
    p.add_argument("--rollback", choices=recovery.ROLLBACKS, default="selective", help="baselines B1-B4")
    asyncio.run(run(p.parse_args()))


if __name__ == "__main__":
    main()
