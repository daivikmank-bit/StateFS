"""Checkpoint store: content-addressed blobs plus manifests renamed into place."""
import json
import os
import tempfile
import time
from pathlib import Path

from . import rpc
from .model import NodeDown, StateFSError, digest


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_atomic(path: Path, data: bytes, before_rename=lambda: None):
    """Readers see either no file or the whole file, even across a crash."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        before_rename()
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    _fsync_dir(path.parent)


class Store:
    def __init__(self, root):
        self.blobs, self.manifests = Path(root) / "blobs", Path(root) / "manifests"
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.manifests.mkdir(parents=True, exist_ok=True)

    def has(self, h):
        return (self.blobs / h).exists()

    def put(self, data):
        h = digest(data)
        if not self.has(h):  # unchanged objects cost nothing
            write_atomic(self.blobs / h, data)
        return h

    def get(self, h):
        data = (self.blobs / h).read_bytes()
        if digest(data) != h:
            raise StateFSError(f"checkpoint store returned bad bytes for {h}")
        return data

    def write_manifest(self, ckpt, entries, before_rename=lambda: None):
        body = json.dumps({"id": ckpt, "versions": entries}, sort_keys=True).encode()
        write_atomic(self.manifests / f"{ckpt:08d}.json", body, before_rename)
        return digest(body)

    def read_manifest(self, ckpt):
        body = (self.manifests / f"{ckpt:08d}.json").read_bytes()
        return json.loads(body), digest(body)

    def manifest_ids(self):
        return sorted(int(p.stem) for p in self.manifests.glob("[0-9]*.json"))


class RemoteStore:
    """The coordinator's store over the network, for nodes on other machines. Blocking, like Store."""

    def __init__(self, addr):
        self.addr = addr

    def _call(self, method, **args):
        for wait in (0.1, 0.5, None):  # blobs are named by hash, so repeating a call is harmless
            try:
                return rpc.call(self.addr, method, timeout=60, **args)
            except NodeDown:
                if wait is None:
                    raise
                time.sleep(wait)  # the coordinator may be restarting

    def put(self, data):
        h = digest(data)
        if not self._call("blob_has", h=h):
            self._call("blob_put", data=data)
        return h

    def get(self, h):
        data = self._call("blob_get", h=h)
        if digest(data) != h:
            raise StateFSError(f"checkpoint store returned bad bytes for {h}")
        return data
