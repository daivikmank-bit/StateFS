import time

import pytest

from apps import w2_research, w3_tools
from faults.injector import Injector
from statefs.cluster import LocalCluster
from statefs.model import NeedsReview, StateFSError


@pytest.fixture
def cluster():
    with LocalCluster() as c:
        yield c


def live(fs):
    return {v["id"] for v in fs.dump()["versions"] if v["status"] == "live"}


def test_w3_graph_matches_hand_drawn(cluster):
    fs = cluster.client()
    w3_tools.run(fs)
    d = fs.dump()
    name = {v["id"]: v["object"] for v in d["versions"]}
    got = {o: set() for o in name.values()}
    for e in d["deps"]:
        got[name[e["child"]]].add(name[e["parent"]])
    assert got == w3_tools.EXPECTED


def test_orphan_across_nodes(cluster):
    """Section 7: tools/7 is lost in a crash; answers/9 on a healthy node must go too."""
    fs = cluster.client()
    out = w3_tools.run(fs)
    before = live(fs)
    # Checkpoint nothing: every tool result is lost, and docs/ was durable at ingest.
    Injector(cluster, fs).crash("tools")
    assert fs.read("answers/chain") is not None
    fs.heal("tools")
    r = fs.dump()["recoveries"][-1]
    assert {v.split("@")[0] for v in r["lost"]} == {f"tools/call_{i}" for i in range(1, 6)}
    assert {v.split("@")[0] for v in r["dead"]} == set(w3_tools.EXPECTED) - {"docs/task"}
    assert "docs/task@1" in live(fs) & before
    assert fs.read("answers/chain") + fs.read("answers/other") == out


def test_checkpointed_work_survives_a_crash(cluster):
    fs = cluster.client()
    list(do() for do in list(w2_research.script(fs))[:-1])
    fs.checkpoint()

    @fs.step(effect="idempotent")
    def late(s):
        s.put("tools/late", b"late", kind="tool")

    @fs.step()
    def use(s):
        s.put("answers/use", s.get("tools/late") + b"!")
    late(), use()
    before, ran = live(fs), fs.executed
    Injector(cluster, fs).crash("tools")
    fs.heal("tools")
    assert {v.split("@")[0] for v in before - live(fs)} == {"tools/late", "answers/use"}
    assert fs.executed - ran == 2


def test_frozen_node_is_fenced(cluster):
    fs = cluster.client()
    out = w2_research.run(fs)
    pid = cluster.procs["tools"].pid
    Injector(cluster, fs).freeze("tools")
    end = time.time() + 10
    while not fs._coord("status")["detected"].get("tools"):
        assert time.time() < end, "freeze was not detected"
        time.sleep(0.05)
    fs.heal()
    assert cluster.procs["tools"].pid != pid
    assert fs.read("answers/final") == out


@pytest.mark.parametrize("during", ["scan", "checkpoint"])
def test_freeze_is_noticed_while_the_coordinator_waits_on_the_node(during):
    """A scan or PREPARE that waits for a frozen node must not delay heartbeat detection."""
    with LocalCluster(scan_interval=0.1 if during == "scan" else 0, timeout=1.0) as c:
        fs = c.client()
        out = w2_research.run(fs)
        Injector(c, fs).freeze("tools")
        start = time.time()
        if during == "checkpoint":
            fs.checkpoint()
        while not (at := fs._coord("status")["detected"].get("tools")):
            assert time.time() - start < 5, "freeze was not detected"
            time.sleep(0.02)
        assert at - start < 3
        assert fs.read("answers/final") == out and time.time() - start < 10


def test_verify_mode_stops_bad_bytes(cluster):
    fs = cluster.client()
    out = w2_research.run(fs)
    fs.checkpoint()
    before, ran = live(fs), fs.executed
    Injector(cluster, fs).tamper("docs/1")
    fs.scan()
    assert live(fs) == before and fs.executed == ran  # bytes restored, nobody saw the bad ones
    assert fs.read("answers/final") == out


def audit_run(observed):
    """One reader before the tampering and one after. Returns the objects undone."""
    with LocalCluster(observed=observed) as c:
        fs = c.client(verify=False)

        @fs.step()
        def read_doc(s, n):
            s.put(f"answers/{n}", s.get("docs/a") + b" " + n.encode())
        fs.ingest("docs/a", b"good")
        read_doc("early")
        Injector(c, fs).tamper("docs/a")
        read_doc("late")
        fs.scan()
        assert fs.read("answers/early") == b"good early" and fs.read("answers/late") == b"good late"
        return {v.split("@")[0] for v in fs.dump()["recoveries"][-1]["dead"]}


def test_observed_hash_spares_early_readers():
    assert audit_run(observed=True) == {"answers/late"}
    assert audit_run(observed=False) == {"answers/early", "answers/late"}  # B5


def test_revoke_and_supply(cluster):
    fs = cluster.client()
    w2_research.run(fs, branches=2)
    before = live(fs)
    fs.revoke("docs/0@1")
    with pytest.raises(NeedsReview):
        fs.read("answers/final")
    assert {v.split("@")[0] for v in before - live(fs)} == {
        "docs/0", "tools/search_0", "answers/0_0", "answers/0_1", "answers/final"}
    fs.supply("docs/0@1", b"corrected")
    assert fs.read("docs/0") == b"corrected"
    assert fs.read("answers/final")
    fs.revoke(next(v for v in live(fs) if v.startswith("docs/0")), b"document 0")
    with LocalCluster() as other:
        assert fs.read("answers/final") == w2_research.run(other.client(), branches=2)


def test_external_steps_never_rerun(cluster):
    fs = cluster.client()
    sent = []

    @fs.step(effect="external")
    def email(s):
        body = s.get("docs/a")
        sent.append(body)
        s.put("tools/receipt", b"ok " + body, kind="tool")

    @fs.step()
    def note(s):
        s.put("answers/note", s.get("tools/receipt"))
    fs.ingest("docs/a", b"hi")
    email(), note()
    Injector(cluster, fs).crash("tools")
    fs.heal("tools")
    status = {v["object"]: v["status"] for v in fs.dump()["versions"]}
    assert sent == [b"hi"] and status["tools/receipt"] == "needs_review" and status["answers/note"] == "dead"
    fs.supply("tools/receipt@2", b"ok hi")
    assert fs.read("answers/note") == b"ok hi" and len(sent) == 1

    @fs.step(effect="external")
    def fails(s):
        sent.append(b"x")
        raise ValueError("lost the reply")
    with pytest.raises(ValueError):
        fails()
    cluster.client()
    assert [s["status"] for s in fs.dump()["steps"] if s["name"] == "fails"] == ["needs_review"]


@pytest.mark.parametrize("same", [True, False])
def test_recompute_policy_is_rebuilt(cluster, same):
    """A lost recompute-policy object undoes its readers only if it comes back different."""
    fs = cluster.client()
    value = [b"cache"]

    @fs.step()
    def derive(s):
        s.put("tools/derived", value[0], kind="kv", policy="recompute")

    @fs.step()
    def use(s):
        s.put("answers/use", s.get("tools/derived", "derived") + b"!")
    derive(), use()
    fs.checkpoint()
    before = live(fs)
    if not same:
        value[0] = b"other"
    Injector(cluster, fs).crash("tools")
    fs.heal("tools")
    assert (live(fs) == before) is same
    assert fs.read("answers/use") == value[0] + b"!"


def test_reading_a_missing_object_fails(cluster):
    fs = cluster.client()

    @fs.step()
    def reads_missing(s):
        s.get("docs/nope")
    with pytest.raises(StateFSError, match="no such object"):
        reads_missing()
