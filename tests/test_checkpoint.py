import pytest

from apps import w3_tools
from faults.injector import Injector
from statefs.checkpoint import Store
from statefs.cluster import LocalCluster
from statefs.model import StateFSError, digest


def valid(store, ckpt):
    """The manifest parses, and every object that should have bytes has good ones."""
    manifest, _ = store.read_manifest(ckpt)
    for v in manifest["versions"]:
        if v["policy"] == "checkpoint":
            store.get(v["hash"])
    return manifest


def test_store_rejects_bad_bytes(tmp_path):
    s = Store(tmp_path)
    h = s.put(b"x")
    assert s.get(h) == b"x"
    (tmp_path / "blobs" / h).write_bytes(b"y")
    with pytest.raises(StateFSError):
        s.get(h)


@pytest.mark.parametrize("point,survives", [
    ("before_prepare", False), ("after_prepare", False), ("before_rename", False),
    ("after_rename", True), ("after_commit", True)])
def test_coordinator_crash_at_each_step(tmp_path, point, survives):
    """Checkpoint 1 commits; the coordinator dies while taking checkpoint 2."""
    from statefs import rpc
    with LocalCluster(tmp_path) as c:
        fs = c.client()
        w3_tools.run(fs)
        assert fs.checkpoint() == 1
        fs.ingest("docs/extra", b"more")
        # Restart the coordinator armed to crash; nodes keep running.
        c.crash_at = point
        c.signal("coordinator")
        c.procs["coordinator"].wait()
        fs._coord("status")  # waits for the restart
        with pytest.raises(StateFSError):
            rpc.call(c.addr, "checkpoint", timeout=30)
        assert fs._coord("checkpoints") == ([1, 2] if survives else [1])
        store = Store(tmp_path / "store")
        for i in fs._coord("checkpoints"):
            valid(store, i)
        nxt = fs.checkpoint()  # and the system still works
        assert nxt == (3 if survives else 2)
        assert any(v["id"].startswith("docs/extra@") for v in valid(store, nxt)["versions"])


def test_node_crash_and_corruption_cannot_commit(tmp_path):
    with LocalCluster(tmp_path) as c:
        fs = c.client()
        out = w3_tools.run(fs)
        inj = Injector(c, fs)
        inj.tamper("tools/call_5")
        fs.checkpoint()  # PREPARE refuses, recovery runs, then it succeeds
        inj.crash("tools")
        fs.checkpoint()
        store = Store(tmp_path / "store")
        for i in fs._coord("checkpoints"):
            assert digest(b"tampered") not in {v["hash"] for v in valid(store, i)["versions"]}
        assert fs.read("answers/chain") + fs.read("answers/other") == out


def test_checkpoint_refuses_good_bytes_built_on_bad_reads(tmp_path):
    with LocalCluster(tmp_path) as c:
        fs = c.client(verify=False)
        fs.ingest("docs/a", b"good")

        @fs.step()
        def summarise(s):
            s.put("answers/a", b"about " + s.get("docs/a"))
        inj = Injector(c, fs)
        v = inj.tamper("docs/a")
        summarise()
        from statefs import rpc
        rpc.call(inj._addrs()["retrieval"], "tamper", version=v, data=b"good")  # the evidence is gone
        fs.checkpoint()
        assert fs.read("answers/a") == b"about good"
