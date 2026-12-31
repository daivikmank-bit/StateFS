"""Client library. The application registers step functions; recovery can then re-run them.

One client drives an application, and it runs one step at a time."""
import functools
import time
from concurrent.futures import ThreadPoolExecutor

import msgpack

from . import rpc
from .model import Corrupt, NeedsReview, NodeDown, Retryable, StateFSError, digest, version_id


class Step:
    """Passed to a step function; the only way for it to touch state."""

    def __init__(self, fs, sid, attempt):
        self._fs, self.id, self.attempt = fs, sid, attempt
        self.key = f"step-{sid}"  # idempotency key: the same on every re-run
        self.reads, self.outputs = [], {}
        self.open, self._expect = True, []

    def _usable(self):
        if not self.open:
            raise StateFSError(f"step {self.id} has ended; its handle cannot be used")

    def get(self, obj, dep_type="data", span=(None, None)):
        self._usable()
        if obj in self.outputs:
            return self.outputs[obj][0]
        vid, h, node, addr = self._fs._coord("resolve", object=obj, step=self.id)
        try:
            data = rpc.call(addr, "read", version=vid, expect=h, verify=self._fs.verify)
        except NodeDown as e:
            e.node = node
            raise
        # Verify mode: the node just checked the hash. Audit mode: hash what arrived, in the background.
        self.reads.append([vid, dep_type, h if self._fs.verify else self._fs._hasher.submit(digest, data), *span])
        self._expect.append(h)
        return data

    def observed(self):
        """The reads, with every background hash finished."""
        for r in self.reads:
            if not isinstance(r[2], str):
                r[2] = r[2].result()
        return self.reads

    def saw_bad_bytes(self):
        return any(r[2] != h for r, h in zip(self.observed(), self._expect))

    def put(self, obj, data, kind="answer", policy="checkpoint"):
        """Buffered: outputs become visible together when the step commits."""
        self._usable()
        if "@" in obj or not isinstance(data, bytes):
            raise StateFSError("object names cannot contain '@', and data must be bytes")
        self.outputs[obj] = (data, kind, policy)


class StateFS:
    def __init__(self, addr, verify=True):
        self.addr, self.verify = tuple(addr), verify
        self.fns = {}
        self.executed = 0  # step functions run, including re-runs
        self._hasher = ThreadPoolExecutor(1)
        self._in_step = None  # name of the step function now running
        self._coord("new_client")

    def _coord(self, method, timeout=60, **args):
        """Coordinator calls ride out a restart of the coordinator while it is unreachable."""
        for _ in range(100):
            try:
                rpc.call(self.addr, "status", timeout=5)
                break
            except NodeDown:
                time.sleep(0.05)
        return rpc.call(self.addr, method, timeout=timeout, **args)

    def _outside_step(self):
        """State touched inside a step but not through its handle would be a dependency nobody records."""
        if self._in_step:
            raise StateFSError(f"step {self._in_step!r} used the client directly; use the step's own get and put")

    # ---- application API -----------------------------------------------

    def step(self, effect="pure"):
        """Register a function. Its arguments must be plain data, as they are stored for re-runs."""
        def register(fn):
            self.fns[fn.__name__] = fn

            @functools.wraps(fn)
            def wrapper(*args):
                return self._run(fn.__name__, list(args), effect)
            return wrapper
        return register

    def ingest(self, obj, data, kind="doc"):
        """External input. Written to the checkpoint store at once: nothing could recompute it."""
        return self._attempt(None, "ingest", [obj], "input", lambda s: s.put(obj, data, kind))

    def read(self, obj):
        """Read outside a step, for final output only: it records no dependency."""
        self._outside_step()
        while True:
            try:
                s = Step(self, 1 << 62, 1)
                vid, h, node, addr = self._coord("resolve", object=obj, step=s.id)
                try:
                    return rpc.call(addr, "read", version=vid, expect=h, verify=True)
                except NodeDown as e:
                    e.node = node
                    raise
            except Retryable as e:
                self._heal_after(e)

    def checkpoint(self):
        self._outside_step()
        while True:
            try:
                return self._coord("checkpoint")
            except Retryable:
                self.heal()

    def snapshot(self):
        """Start a checkpoint of the state as it is now and return at once; steps can run meanwhile."""
        self._outside_step()
        while True:
            try:
                return self._coord("snapshot")
            except Retryable:
                self.heal()

    def snapshot_wait(self):
        """Wait for `snapshot`. If a fault aborted it, recover and take an ordinary checkpoint instead."""
        self._outside_step()
        try:
            return self._coord("snapshot_result")
        except Retryable:
            self.heal()
            return self.checkpoint()

    def revoke(self, version, replacement=None):
        """F3: declare a version bad. Without a replacement, its dependents wait for `supply`."""
        self._outside_step()
        self._coord("revoke", version=version)
        if replacement is None:
            return self.heal()
        self._coord("heal")  # undo first, so the replacement has a gap to fill
        self.supply(version, replacement)

    def supply(self, version, data):
        """Fill in a value that is in review, then re-run what was waiting for it."""
        self._outside_step()
        while True:
            try:
                node, inc = self._write(version.rsplit("@", 1)[0], version + "#supplied", data, True)
                # Recovery loads the bytes from the store under the new version's own id.
                self._coord("supply", version=version, hash=digest(data), size=len(data), node=node, incarnation=inc)
                return self.heal()
            except Retryable as e:
                self._heal_after(e)

    def scan(self):
        """Run an integrity scan and repair whatever it finds."""
        self._outside_step()
        if self._coord("scan"):
            self.heal()

    def dump(self):
        self._outside_step()
        return self._coord("dump")

    # ---- execution -----------------------------------------------------

    def _run(self, name, args, effect):
        def body(s):
            self.executed += 1
            return self.fns[name](s, *args)
        return self._attempt(None, name, args, effect, body)

    def _attempt(self, sid, name, args, effect, body, replaying=False):
        self._outside_step()
        while True:
            try:
                sid, attempt = self._coord("begin", name=name, args=msgpack.packb(args), effect=effect, step=sid)
            except Retryable:
                if replaying:
                    raise
                self.heal()
                continue
            s = Step(self, sid, attempt)
            try:
                result = self._call(name, body, s, effect)
                while True:
                    try:
                        self._commit(s, effect)
                        return result
                    except Retryable as e:
                        if effect != "external":
                            raise
                        # The action happened. Retry only the bookkeeping, unless an input was undone.
                        self._heal_after(e)
                        if any(v["id"] in {r[0] for r in s.reads} and v["status"] != "live"
                               for v in self.dump()["versions"]):
                            raise
            except Retryable as e:
                self._coord("abort", step=sid)
                if effect == "external":
                    raise NeedsReview(f"external step {sid} ({name}) may have acted: {e}") from e
                if replaying:
                    raise
                self._heal_after(e)
            except BaseException:
                self._coord("abort", step=sid)
                raise

    def _call(self, name, body, s, effect):
        self._in_step = name
        try:
            return body(s)
        except Retryable:
            raise
        except Exception as e:
            # Audit mode lets bad bytes through, and they may simply fail to parse.
            if effect != "external" and s.saw_bad_bytes():
                raise Corrupt(f"step {s.id} ({name}) read bad bytes: {e!r}") from e
            raise
        finally:
            self._in_step, s.open = None, False

    def _write(self, obj, vid, data, durable):
        node, addr = self._coord("where", object=obj)
        try:
            return node, rpc.call(addr, "write", version=vid, data=data, durable=durable, timeout=30)
        except NodeDown as e:
            e.node = node
            raise

    def _commit(self, s, effect):
        outs = []
        for obj, (data, kind, policy) in s.outputs.items():
            node, inc = self._write(obj, version_id(obj, s.id, s.attempt), data, effect == "input")
            outs.append([obj, kind, policy, digest(data), len(data), node, inc])
        for obj, vid in self._coord("commit", step=s.id, reads=s.observed(), outputs=outs).items():
            self._write(obj, vid, s.outputs[obj][0], False)

    def _heal_after(self, e):
        self.heal(getattr(e, "node", None), isinstance(e, Corrupt))

    def heal(self, suspect=None, check=False):
        """Recover until the coordinator reports a verified state."""
        self._outside_step()
        for _ in range(50):
            todo = self._coord("heal", timeout=120, suspect=suspect, check=check)
            suspect, check = None, False
            if not todo:
                return
            for sid, name, args, effect in todo:
                args = msgpack.unpackb(args)

                def body(s, name=name, args=args):
                    self.executed += 1
                    return self.fns[name](s, *args)
                try:
                    self._attempt(sid, name, args, effect, body, replaying=True)
                except Retryable as e:  # another fault arrived: plan again
                    suspect, check = getattr(e, "node", None), isinstance(e, Corrupt)
                    break
        raise StateFSError("recovery did not converge")
