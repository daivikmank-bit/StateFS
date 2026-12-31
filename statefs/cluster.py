"""Runs a coordinator and nodes as local processes, and restarts any that die."""
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from . import rpc
from .client import StateFS
from .model import NODES, NodeDown

ROOT = Path(__file__).resolve().parent.parent


class LocalCluster:
    def __init__(self, root=None, scan_interval=0.0, observed=True, crash_at=None, timeout=1.0, rollback="selective",
                 remote_store=False):
        self._tmp = None if root else tempfile.TemporaryDirectory(prefix="statefs-")
        self.root = Path(root or self._tmp.name)
        self.extra = ["--scan-interval", str(scan_interval), "--timeout", str(timeout), "--rollback", rollback]
        if not observed:
            self.extra.append("--no-observed-hash")
        self.remote_store = remote_store  # nodes reach the store through the coordinator
        self.crash_at, self.port, self.procs = crash_at, 0, {}
        self.stop = threading.Event()

    def _spawn(self, module, *args, env=None, **kw):
        return subprocess.Popen([sys.executable, "-m", module, *args], cwd=ROOT, env={**os.environ, **(env or {})}, **kw)

    def _coordinator(self):
        env = {"STATEFS_CRASH_AT": self.crash_at} if self.crash_at else None
        self.crash_at = None  # only the first process crashes
        p = self._spawn("statefs.coordinator", "--db", str(self.root / "meta.db"), "--store", str(self.root / "store"),
                        "--port", str(self.port), *self.extra, env=env, stdout=subprocess.PIPE, text=True)
        self.port = int(p.stdout.readline())
        self.procs["coordinator"] = p

    def _node(self, name):
        self.procs[name] = self._spawn("statefs.node", "--name", name, "--coord", f"127.0.0.1:{self.port}",
                                       "--faults", *([] if self.remote_store else ["--store", str(self.root / "store")]))

    def _supervise(self):
        while not self.stop.wait(0.05):
            if self.procs["coordinator"].poll() is not None:
                self._coordinator()
            try:
                states = rpc.call(self.addr, "status", timeout=2)["nodes"]
            except NodeDown:
                continue
            for name in NODES:
                p = self.procs[name]
                if p.poll() is not None or (states.get(name) == "down" and not self.stop.is_set()):
                    p.kill()  # a frozen process must not come back
                    p.wait()
                    self._node(name)
                    self._await(lambda: rpc.call(self.addr, "status")["nodes"].get(name) not in (None, "down"))

    def _await(self, ready, limit=20):
        end = time.monotonic() + limit
        while time.monotonic() < end and not self.stop.is_set():
            try:
                if ready():
                    return
            except NodeDown:
                pass
            time.sleep(0.02)

    @property
    def addr(self):
        return ("127.0.0.1", self.port)

    def signal(self, name, sig=signal.SIGKILL):
        self.procs[name].send_signal(sig)

    def client(self, **kw):
        return StateFS(self.addr, **kw)

    def __enter__(self):
        self._coordinator()
        for n in NODES:
            self._node(n)
        self._await(lambda: len(rpc.call(self.addr, "status")["nodes"]) == len(NODES))
        self.thread = threading.Thread(target=self._supervise, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()
        for p in self.procs.values():
            p.kill()
            p.wait()
        self.procs["coordinator"].stdout.close()
        rpc.close_all()
        if self._tmp:
            self._tmp.cleanup()
