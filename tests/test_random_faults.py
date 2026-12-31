"""Random faults at random points; the expected undo set comes from the injector's own oracle."""
import random

import pytest

from apps import w2_research
from faults.injector import Injector, descendants
from statefs.cluster import LocalCluster
from statefs.model import place

NODES = ["inference", "retrieval", "tools"]


@pytest.fixture(scope="module")
def want():
    """The fault-free answer."""
    with LocalCluster() as clean:
        return w2_research.run(clean.client(), branches=3)


def one(seed, want):
    rng = random.Random(seed)
    with LocalCluster(timeout=5, remote_store=seed % 2 == 1) as c:  # a loaded machine must not look like a second crash
        fs = c.client(verify=rng.random() < 0.5)
        inj = Injector(c, fs)
        steps = list(w2_research.script(fs, branches=3))
        ckpt, hit = rng.randrange(1, len(steps)), rng.randrange(3, len(steps))
        faults = rng.sample(["tamper", "crash", "revoke"], rng.choice([1, 1, 2]))  # two = F5
        durable, wrong, waiting = set(), None, False
        for i, do in enumerate(steps):
            if i == hit:
                if waiting:
                    fs.snapshot_wait()
                # Apply the faults, then compare what StateFS undid with the oracle.
                d = fs.dump()
                alive = [v for v in d["versions"] if v["status"] == "live"]
                durable |= {v["id"] for v in alive if v["object"].startswith("docs/")}
                roots, revoked = set(), None
                if "revoke" in faults:
                    revoked = rng.choice([v for v in alive if v["object"].startswith("docs/")])
                    roots.add(revoked["id"])
                if "tamper" in faults:
                    v = rng.choice(alive)
                    inj.tamper(v["object"])
                    if v["id"] not in durable:
                        roots.add(v["id"])  # no good copy exists
                if "crash" in faults:
                    node = rng.choice(NODES)
                    inj.crash(node)
                    c.procs[node].wait()
                    roots |= {v["id"] for v in alive if place(v["object"]) == node and v["id"] not in durable}
                    fs._coord("heal", suspect=node, timeout=60)
                if revoked:
                    fs.revoke(revoked["id"], f"document {revoked['object'][5:]}".encode())
                fs.scan()
                fs.heal()
                after = {v["id"]: v["status"] for v in fs.dump()["versions"]}
                undone = {v["id"] for v in alive if after[v["id"]] != "live"}
                expected = descendants(d, roots)
                wrong = (undone - expected, expected - undone)
            do()
            if i == ckpt:
                if seed % 3:
                    fs.checkpoint()
                else:  # later steps run while it is being written
                    fs.snapshot()
                    waiting = True
                durable |= {v["id"] for v in fs.dump()["versions"] if v["status"] == "live"}
        assert wrong == (set(), set()), (seed, faults, wrong, fs.dump()["recoveries"], fs._coord("status"))
        assert fs.read("answers/final") == want, (seed, faults)


@pytest.mark.parametrize("seed", range(100))
def test_random_faults(seed, want):
    one(seed, want)
