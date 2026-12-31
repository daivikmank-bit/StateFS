"""W1 and W4, the KV cache as live state (F4), the baselines, and the ban on hidden reads."""
import random

import pytest

from apps import w1_chat, w2_research, w3_tools, w4_shared
from faults.injector import Injector, descendants
from statefs.cluster import LocalCluster
from statefs.model import StateFSError
from statefs.recovery import ROLLBACKS

torch = pytest.importorskip("torch")
from apps import w1_kv  # noqa: E402
from statefs import kv  # noqa: E402

torch.set_num_threads(1)  # identical batch shapes and one thread: rebuilt segments are normally byte-identical


@pytest.fixture
def cluster():
    with LocalCluster(timeout=5) as c:
        yield c


@pytest.fixture(scope="module")
def model():
    return w1_kv.tiny_model()


def live(fs):
    return {v["id"] for v in fs.dump()["versions"] if v["status"] == "live"}


def names(versions):
    return {v.split("@")[0] for v in versions}


def flip(data):
    """Change tensor bytes but keep a valid safetensors file."""
    return data[:-2] + bytes([data[-2] ^ 0x40, data[-1] ^ 1])


def raw(fs, obj):
    return fs.read(obj)


def chat(fs, model, **kw):
    for do in w1_kv.script(fs, model, **kw):
        do()


# ---- W1 and W4 ---------------------------------------------------------

def test_linear_chat_gains_nothing(cluster):
    fs = cluster.client()
    out = w1_chat.run(fs)
    before = live(fs)
    fs.revoke("conv/u2@5", b"user turn 2")
    assert names(before - live(fs)) == {"conv/u2", "conv/a2", "conv/a3", "conv/a4", "conv/a5"}
    assert fs.read("conv/a5") == out


def test_poisoned_shared_document(cluster):
    fs = cluster.client()
    w4_shared.run(fs)
    before = live(fs)
    fs.revoke("docs/shared@1", b"fixed policy")
    assert names(before - live(fs)) == {"docs/shared"} | {f"answers/s{n}_{i}" for n in range(3) for i in range(2)}


# ---- F4 and the KV cache -----------------------------------------------

def test_kv_segment_is_rebuilt_and_bad_output_undone(cluster, model):
    """Tamper with a segment in audit mode: only output generated from the bad cache is undone."""
    fs = cluster.client(verify=False)
    steps = list(w1_kv.script(fs, model))
    for do in steps[:6]:  # two whole turns
        do()
    early = live(fs)
    good = raw(fs, "kv/1")
    Injector(cluster, fs).tamper("kv/1", flip(good))
    for do in steps[6:9]:  # turn 2 reads the bad segment
        do()
    before = live(fs)
    fs.scan()
    assert names(before - live(fs)) == {"kv/2", "conv/a2"}
    assert early <= live(fs) and raw(fs, "kv/1") == good
    for do in steps[9:]:
        do()
    # I4: the repaired cache matches a full recompute.
    n = 4
    text = b"".join((raw(fs, f"conv/a{i - 1}") if i else b"") + raw(fs, f"conv/u{i}") for i in range(n))
    with torch.no_grad():
        full = model(w1_kv.ids(text), use_cache=True).cache
    assert kv.max_error(kv.from_bytes([raw(fs, f"kv/{i}") for i in range(n)]), full) < 1e-5


def test_unparseable_segment_is_a_fault_not_a_crash(cluster, model):
    fs = cluster.client(verify=False)
    steps = list(w1_kv.script(fs, model, turns=2))
    for do in steps[:4]:
        do()
    Injector(cluster, fs).tamper("kv/0", b"garbage")
    for do in steps[4:]:
        do()
    with LocalCluster(timeout=5) as other:
        clean = other.client()
        chat(clean, model, turns=2)
        assert fs.read("conv/a1") == clean.read("conv/a1")


def test_kv_checkpoints_are_incremental(tmp_path, model):
    with LocalCluster(tmp_path, timeout=5) as c:
        fs = c.client()
        steps = list(w1_kv.script(fs, model, turns=3, policy="checkpoint"))
        blobs = lambda: {p.name for p in (tmp_path / "store" / "blobs").iterdir()}
        for do in steps[:6]:
            do()
        fs.checkpoint()
        old = blobs()
        for do in steps[6:]:
            do()
        mid = blobs()
        fs.checkpoint()
        added = {v["object"] for v in fs.dump()["versions"] if v["hash"] in blobs() - mid}
        assert added == {"kv/2", "conv/a2"} and old <= blobs()  # nothing older is written again
        before, ran = live(fs), fs.executed
        Injector(c, fs).crash("inference")
        fs.heal("inference")
        assert live(fs) == before and fs.executed == ran  # the replacement node matches by hash


@pytest.mark.parametrize("seed", range(12))
def test_random_kv_faults(cluster, model, seed):
    """F4 alone or with a crash or a revoked turn, at a random point."""
    rng = random.Random(seed)
    fs = cluster.client(verify=rng.random() < 0.5)
    inj = Injector(cluster, fs)
    steps = list(w1_kv.script(fs, model, turns=3, policy=rng.choice(["recompute", "checkpoint"])))
    hit, late = rng.randrange(2, len(steps)), rng.randrange(0, 3)
    for i, do in enumerate(steps):
        if i == hit:
            obj = rng.choice([v["object"] for v in fs.dump()["versions"] if v["kind"] == "kv" and v["status"] == "live"])
            inj.tamper(obj, flip(raw(fs, obj)))
        if i == min(hit + late, len(steps) - 1):
            other = rng.choice([None, "crash", "revoke"])
            if other == "crash":
                inj.crash("inference")
                cluster.procs["inference"].wait()
                fs.heal("inference")
            elif other == "revoke":
                fs.revoke(inj.live("conv/u0")["id"], b"user turn 0: tell me more. ")
            fs.scan()
        do()
    fs.scan()
    with LocalCluster(timeout=5) as c:
        clean = c.client()
        chat(clean, model, turns=3)
        assert fs.read("conv/a2") == clean.read("conv/a2")


# ---- baselines ---------------------------------------------------------

@pytest.mark.parametrize("fault", ["tamper", "crash", "revoke"])
@pytest.mark.parametrize("how", ROLLBACKS)
def test_baselines_reach_the_fault_free_answer(how, fault):
    with LocalCluster(rollback=how, timeout=5) as c:
        fs = c.client(verify=False)
        steps = list(w2_research.script(fs, branches=3))
        with LocalCluster(timeout=5) as other:
            want = w2_research.run(other.client(), branches=3)
        inj = Injector(c, fs)
        for i, do in enumerate(steps):
            if i == 5:
                fs.checkpoint()
            if i == 7:  # refine 0 of branch 1; the searches of branches 0 and 1 are in the checkpoint
                if fault == "tamper":
                    inj.tamper("tools/search_1")
                elif fault == "crash":
                    inj.crash("tools")
                    c.procs["tools"].wait()
                    fs.heal("tools")
                else:
                    fs.revoke(inj.live("docs/1")["id"], b"document 1")
            do()
        fs.scan()
        assert fs.read("answers/final") == want
        assert not descendants(fs.dump(), {v["id"] for v in fs.dump()["versions"] if v["status"] == "dead"}
                               ) & live(fs)


def undone(how):
    with LocalCluster(rollback=how, timeout=5) as c:
        fs = c.client()
        steps = list(w2_research.script(fs, branches=2, depth=2))
        for i, do in enumerate(steps):
            if i == 5:
                fs.checkpoint()  # docs, searches and answers/0_0
            do()
        before = live(fs)
        fs.revoke(Injector(c, fs).live("answers/1_0")["id"], b"replacement")
        assert fs.read("answers/1_0") == b"replacement" and fs.read("answers/final")
        return names(before - live(fs))


def test_what_each_baseline_undoes():
    after = {"answers/1_0", "answers/0_1", "answers/1_1", "answers/final"}
    assert undone("selective") == {"answers/1_0", "answers/1_1", "answers/final"}
    assert undone("log-replay") == undone("checkpoint") == after
    assert undone("restart") == undone("recompute") == after | {"tools/search_0", "tools/search_1", "answers/0_0"}


# ---- detection times ---------------------------------------------------

def test_detection_time_is_recorded(cluster):
    import time
    fs = cluster.client()
    w3_tools.run(fs)
    t = time.time()
    v = Injector(cluster, fs).tamper("tools/call_1")
    fs.scan()
    first = fs.dump()["recoveries"][-1]
    assert t <= first["detected"][v] <= first["start"] <= time.time()


# ---- no hidden reads ---------------------------------------------------

@pytest.mark.parametrize("use", [
    lambda fs: fs.read("docs/a"), lambda fs: fs.dump(), lambda fs: fs.ingest("docs/b", b"x"),
    lambda fs: fs.checkpoint(), lambda fs: fs.scan(), lambda fs: fs.heal()])
def test_client_is_refused_inside_a_step(cluster, use):
    fs = cluster.client()
    fs.ingest("docs/a", b"a")

    @fs.step()
    def sneaky(s):
        use(fs)
        s.put("answers/x", b"x")
    with pytest.raises(StateFSError, match="directly"):
        sneaky()
    assert fs.read("docs/a") == b"a"  # and the client still works


def test_step_handle_cannot_outlive_its_step(cluster):
    fs = cluster.client()
    kept = []

    @fs.step()
    def leak(s):
        kept.append(s)
        s.put("answers/x", b"x")
    leak()
    with pytest.raises(StateFSError, match="has ended"):
        kept[0].get("answers/x")


def test_workload_steps_reach_nothing_but_their_handle(cluster, model):
    """Static check: no step function closes over the client or any mutable container, or opens files."""
    fs = cluster.client()
    fns = {}
    for script in (w1_chat.script(fs), w2_research.script(fs), w4_shared.script(fs), w1_kv.script(fs, model)):
        next(script)  # registers the functions
        fns.update({f"{len(fns)}:{k}": f for k, f in fs.fns.items()})
        fs.fns.clear()
    w3_tools.run(fs)
    fns.update({f"w3:{k}": f for k, f in fs.fns.items()})
    assert len(fns) >= 9
    for name, fn in fns.items():
        fn = getattr(fn, "__wrapped__", fn)
        for cell in fn.__closure__ or ():
            v = cell.cell_contents
            assert callable(v) or isinstance(v, (int, str, bytes)), (name, v)
            assert v is not fs, name
        assert not {"open", "globals", "read", "dump"} & set(fn.__code__.co_names), name
