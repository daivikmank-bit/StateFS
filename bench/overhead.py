"""What StateFS costs when nothing fails: time per step, checkpoint time and storage.

A step reads one object and writes one. "none" is the same work on a Python dict. The LLM stand-in is
instant, so these are absolute costs to set against real steps, which take seconds."""
import csv
import os
import statistics
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from statefs.cluster import LocalCluster  # noqa: E402

STEPS, EVERY = 60, 10


def mark(data, i):
    return i.to_bytes(4, "big") + data[4:]


def run(size, mode):
    state, times, saves = os.urandom(size), [], []
    if mode == "none":
        d = {"answers/0": state}
        for i in range(1, STEPS + 1):
            t = time.perf_counter()
            d[f"answers/{i}"] = mark(d[f"answers/{i - 1}"], i)
            times.append(time.perf_counter() - t)
        return times, [], 0
    with tempfile.TemporaryDirectory() as tmp, LocalCluster(tmp, timeout=5) as c:
        fs = c.client(verify=mode == "verify")

        @fs.step()
        def work(s, i):
            s.put(f"answers/{i}", mark(s.get(f"answers/{i - 1}"), i))
        fs.ingest("answers/0", state)
        for i in range(1, STEPS + 1):
            t = time.perf_counter()
            work(i)
            times.append(time.perf_counter() - t)
            if i % EVERY == 0:
                t = time.perf_counter()
                fs.checkpoint()
                saves.append(time.perf_counter() - t)
        stored = sum(p.stat().st_size for p in (Path(tmp) / "store").rglob("*") if p.is_file())
    return times, saves, stored


def p95(v):
    return sorted(v)[-(-95 * len(v) // 100) - 1]


rows = []
for size in (1 << 10, 1 << 20, 16 << 20):
    for mode in ("none", "verify", "audit"):
        times, saves, stored = run(size, mode)
        ms = lambda f, v: round(f(v) * 1000, 3) if v else ""
        rows.append(dict(object_KiB=size >> 10, mode=mode, step_ms=ms(statistics.median, times), step_ms_p95=ms(p95, times),
                         checkpoint_ms=ms(statistics.median, saves), stored_MiB=round(stored / 2**20, 2)))
        print(rows[-1], flush=True)
out = ROOT / "bench/out/overhead.csv"
out.parent.mkdir(parents=True, exist_ok=True)
with open(out, "w", newline="") as f:
    w = csv.DictWriter(f, rows[0])
    w.writeheader()
    w.writerows(rows)
