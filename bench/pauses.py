"""Checkpoint pause, checkpoint interval, and recovery time against state size (plan, section 11).

  python bench/pauses.py      # keep the machine awake and idle"""
import csv
import os
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from faults.injector import Injector  # noqa: E402
from statefs.cluster import LocalCluster  # noqa: E402

MIB = 1 << 20
REPEATS = 5


def timed(fn):
    t = time.perf_counter()
    fn()
    return (time.perf_counter() - t) * 1000


def app(fs):
    @fs.step()
    def make(s, name, size):
        s.put(name, os.urandom(size))
    return make


def pauses(total):
    """`total` MiB of new state in 8 objects. How long is the application stopped?"""
    rows = {"stop": [], "snapshot": [], "commit": [], "idle_step": [], "busy_step": []}
    for _ in range(REPEATS):
        with LocalCluster(timeout=5) as c:
            fs = c.client()
            make = app(fs)
            n = 0

            def fill():
                nonlocal n
                for _ in range(8):
                    make(f"answers/{n}", total * MIB // 8)
                    n += 1
            fill()
            rows["stop"].append(timed(fs.checkpoint))
            for i in range(20):
                rows["idle_step"].append(timed(lambda: make(f"tools/i{i}", 1024)))
            fill()
            before, start = len(fs._coord("checkpoints")), time.perf_counter()
            rows["snapshot"].append(timed(fs.snapshot))
            i = 0
            while len(fs._coord("checkpoints")) == before:
                rows["busy_step"].append(timed(lambda: make(f"tools/b{i}", 1024)))
                i += 1
            rows["commit"].append((time.perf_counter() - start) * 1000)
            fs.snapshot_wait()
    return {k: round(statistics.median(v), 2) if v else "" for k, v in rows.items()}


def interval(every, method):
    """48 steps that each write 1 MiB. Mean time per step, checkpoints included."""
    with LocalCluster(timeout=5) as c:
        fs = c.client()
        make = app(fs)
        make("answers/warm", 1024)

        def run():
            running = False
            for i in range(1, 49):
                make(f"answers/{i}", MIB)
                if every and i % every == 0:
                    if method == "stop":
                        fs.checkpoint()
                    else:
                        if running:
                            fs.snapshot_wait()  # one at a time
                        fs.snapshot()
                        running = True
            if running:
                fs.snapshot_wait()
        return timed(run) / 48


def recovery(total):
    """Crash a node that holds `total` MiB, all of it checkpointed. Time from the alert to verified state."""
    out = []
    for _ in range(REPEATS):
        with LocalCluster(timeout=1) as c:
            fs = c.client()
            make = app(fs)
            for i in range(8):
                make(f"answers/{i}", total * MIB // 8)
            fs.checkpoint()
            Injector(c, fs).crash("inference")
            while not (alert := fs._coord("status")["detected"].get("inference")):
                time.sleep(0.005)
            fs.heal()
            out.append((time.time() - alert) * 1000)
            assert fs.executed == 8  # nothing had to be re-run
    return round(statistics.median(out), 1)


def main():
    rows = []

    def add(**r):
        rows.append({"measure": "", "MiB": "", "every": "", "method": "", "ms": "", **r})
        print(rows[-1], flush=True)
    for total in (1, 16, 128):
        for k, v in pauses(total).items():
            add(measure="pause", MiB=total, method=k, ms=v)
    add(measure="interval", every="never", method="none", ms=round(statistics.median(interval(0, "stop") for _ in range(3)), 2))
    for every in (1, 4, 16):
        for method in ("stop", "snapshot"):
            add(measure="interval", every=every, method=method,
                ms=round(statistics.median(interval(every, method) for _ in range(3)), 2))
    for total in (1, 16, 128, 512):
        add(measure="recovery", MiB=total, ms=recovery(total))
    out = ROOT / "bench/out/pauses.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, rows[0])
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
