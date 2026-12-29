"""Injects faults behind the API's back, and predicts what each must undo."""
import signal

from statefs import rpc


class Injector:
    def __init__(self, cluster, fs):
        self.cluster, self.fs = cluster, fs

    def live(self, obj):
        return next(v for v in self.fs.dump()["versions"] if v["object"] == obj and v["status"] == "live")

    def tamper(self, obj, data=b"tampered"):
        """F1."""
        v = self.live(obj)
        port = next(a for n, a in self._addrs().items() if n == v["node"])
        rpc.call(port, "tamper", version=v["id"], data=data)
        return v["id"]

    def _addrs(self):
        return {n: rpc.call(self.cluster.addr, "where", object=o)[1]
                for n, o in (("inference", "answers/x"), ("retrieval", "docs/x"), ("tools", "tools/x"))}

    def crash(self, node):
        """F2."""
        self.cluster.signal(node, signal.SIGKILL)

    def freeze(self, node):
        """F2: the process is alive but silent."""
        self.cluster.signal(node, signal.SIGSTOP)


def descendants(dump, roots):
    """Fixed point over live versions. Deliberately not the code under test."""
    live = {v["id"] for v in dump["versions"] if v["status"] == "live"}
    hit = set(roots)
    while True:
        more = {d["child"] for d in dump["deps"] if d["parent"] in hit and d["child"] in live} - hit
        if not more:
            return hit
        hit |= more
