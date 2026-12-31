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
@pytest.mark.parametrize("method", ["checkpoint", "snapshot"])
def test_coordinator_crash_at_each_step(tmp_path, point, survives, method):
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
            rpc.call(c.addr, method, timeout=30)
            rpc.call(c.addr, "snapshot_result", timeout=30)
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


def test_snapshot_is_the_cut_and_does_not_stop_steps(tmp_path):
    """Steps that commit while the snapshot is being written are not in it, and are not delayed by it."""
    import time
    with LocalCluster(tmp_path, timeout=5) as c:
        fs = c.client()

        @fs.step()
        def big(s, i):
            s.put(f"answers/big_{i}", bytes([i]) * (32 << 20))

        @fs.step()
        def small(s, i):
            s.put(f"tools/small_{i}", b"x%d" % i, kind="tool")
        for i in range(6):
            big(i)
        cut = {v["id"] for v in fs.dump()["versions"]}
        fs.snapshot()
        during = 0
        while not fs._coord("checkpoints"):
            small(during)
            during += 1
            assert during < 10_000
        assert during > 5
        assert {v["id"] for v in valid(Store(tmp_path / "store"), fs.snapshot_wait())["versions"]} == cut


@pytest.mark.parametrize("remote", [False, True])
@pytest.mark.parametrize("fault", ["tamper", "crash", "revoke"])
def test_fault_during_a_snapshot_never_commits_undone_state(tmp_path, fault, remote):
    with LocalCluster(tmp_path, timeout=5, remote_store=remote) as c:
        fs = c.client()
        out = w3_tools.run(fs)
        inj = Injector(c, fs)
        if fault == "tamper":
            inj.tamper("tools/call_1")
        fs.snapshot()
        if fault == "crash":
            inj.crash("tools")
        elif fault == "revoke":
            fs.revoke(inj.live("tools/call_1")["id"], fs.read("tools/call_1"))
        last = fs.snapshot_wait()
        store = Store(tmp_path / "store")
        for i in fs._coord("checkpoints"):
            assert digest(b"tampered") not in {v["hash"] for v in valid(store, i)["versions"]}
        fs.checkpoint()
        assert last and fs.read("answers/chain") + fs.read("answers/other") == out


def test_nodes_without_the_store_folder_survive_restarts(tmp_path):
    """Blobs through the coordinator, across a coordinator restart and a node crash."""
    with LocalCluster(tmp_path, timeout=5, remote_store=True) as c:
        fs = c.client()
        out = w3_tools.run(fs)
        assert fs.checkpoint() == 1
        c.signal("coordinator")
        c.procs["coordinator"].wait()
        fs.ingest("docs/extra", b"more")
        assert fs.checkpoint() == 2
        ran = fs.executed
        Injector(c, fs).crash("tools")
        fs.heal("tools")
        assert fs.executed == ran and fs.read("answers/chain") + fs.read("answers/other") == out
