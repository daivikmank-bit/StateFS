"""How much work each system keeps, and how long recovery takes (plan, section 11).

  python bench/recovery.py            # work kept, all scenarios, 20 seeds, in parallel
  python bench/recovery.py --timing   # fault -> alert -> recovered, one run at a time

"Work kept" = 1 - results undone / results that existed when recovery started; ingested data is not counted.
In these workloads every step makes one result with one call to the LLM stand-in, so `rerun` also counts
LLM calls repeated. A revoked result is undone but not re-run, because a replacement is supplied."""
import argparse
import csv
import os
import random
import statistics
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from apps import w1_chat, w2_research, w4_shared  # noqa: E402
from faults.injector import Injector, descendants  # noqa: E402
from statefs.cluster import LocalCluster  # noqa: E402

W2_STEPS = 24  # produced steps before the merge


def script(fs, workload, params):
    if workload == "w1":
        return w1_chat.script(fs, turns=25)
    if workload == "w4":
        return w4_shared.script(fs, sessions=8, readers=params["readers"], depth=3)
    b = params["branches"]
    return w2_research.script(fs, branches=b, depth=W2_STEPS // b - 1)


def cluster(system, **kw):
    if system == "no-observed-hash":
        return LocalCluster(observed=False, **kw)
    return LocalCluster(rollback="selective" if system == "statefs" else system, **kw)


def live_ids(dump):
    return {v["id"] for v in dump["versions"] if v["status"] == "live"}


def made_ids(dump):
    """Versions that a step produced, as opposed to ingested ones."""
    steps = {s["id"] for s in dump["steps"] if s["effect"] != "input"}
    return {v["id"] for v in dump["versions"] if v["step"] in steps}


def one(job):
    """One run with one fault. Returns a CSV row."""
    c, system, seed = job
    rng = random.Random(seed)
    with cluster(system, timeout=5) as cl:  # a loaded machine must not look like a crash
        fs = cl.client(verify=False)
        inj = Injector(cl, fs)
        steps = list(script(fs, c["workload"], c["params"]))
        delay = c["delay"] if c["fault"] == "tamper" else 0
        hit = rng.randrange(c["inputs"] + 1, len(steps) - delay + 1)
        row, durable = None, set()  # durable: versions in a checkpoint
        for i in range(len(steps) + 1):
            if i == hit:
                before = fs.dump()
                alive = [v for v in before["versions"] if v["id"] in live_ids(before) & made_ids(before)]
                victim = inj.live(c["target"]) if c["target"] else rng.choice(alive)
                if c["fault"] == "tamper":
                    inj.tamper(victim["object"])
            if i == hit + delay:
                now, ran = fs.dump(), fs.executed
                if c["fault"] == "tamper":
                    # The injector knows who read the object after it was changed.
                    old = {v["id"] for v in before["versions"]}
                    roots = {d["child"] for d in now["deps"] if d["parent"] == victim["id"]} - old
                    if victim["id"] not in durable and not c["target"]:  # ingested targets always have a good copy
                        roots.add(victim["id"])
                    fs.scan()
                elif c["fault"] == "crash":
                    roots = {v["id"] for v in alive if v["node"] == victim["node"]} - durable
                    inj.crash(victim["node"])
                    cl.procs[victim["node"]].wait()
                    fs.heal(victim["node"])
                else:
                    roots = {victim["id"]}
                    fs.revoke(victim["id"], fs.read(victim["object"]))
                expected, undone = descendants(now, roots), live_ids(now) - live_ids(fs.dump())
                rerun = fs.executed - ran
                row = dict(scenario=c["name"], workload=c["workload"], branches=c["params"].get("branches", ""),
                           fault=c["fault"], delay=delay, system=system, seed=seed, done=ran, rerun=rerun,
                           kept=round(1 - len(undone & made_ids(now)) / ran, 4), missed=len(expected - undone), extra=len(undone - expected))
            if i == len(steps):
                return row
            steps[i]()
            # No checkpoint while a fault is hidden: its PREPARE would find the fault early.
            if not hit <= i + 1 <= hit + delay and (i + 1) % c["checkpoint_every"] == 0:
                fs.checkpoint()
                durable |= live_ids(fs.dump())


def conditions(spec):
    for s in spec["scenarios"]:
        for key, values in (s.get("vary") or {"": [None]}).items():
            for value in values:
                params, delay = dict(s.get("params", {})), s.get("delay", 0)
                if key == "delay":
                    delay = value
                elif key:
                    params[key] = value
                inputs = {"w1": 1, "w2": params.get("branches"), "w4": 9}[s["workload"]]  # ingests before the first step
                for fault in s["faults"]:
                    systems = [x for x in s.get("systems", spec["systems"])
                               if fault == "tamper" or x != "no-observed-hash"]  # it only matters for changed bytes
                    yield dict(name=s["name"], workload=s["workload"], params=params, fault=fault, delay=delay, target=s.get("target"),
                               inputs=inputs, checkpoint_every=spec["checkpoint_every"]), systems


def save(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, rows[0])
        w.writeheader()
        w.writerows(rows)


def p95(values):
    return sorted(values)[-(-95 * len(values) // 100) - 1]


def work_kept(a):
    spec = yaml.safe_load((ROOT / "faults/scenarios.yaml").read_text())
    jobs = [(c, s, seed) for c, systems in conditions(spec) for s in systems for seed in range(a.seeds)]
    with ProcessPoolExecutor(a.workers) as pool:
        rows = list(pool.map(one, jobs, chunksize=4))
    save(a.out or ROOT / "bench/out/recovery.csv", rows)
    groups = {}
    for r in rows:
        groups.setdefault((r["scenario"], r["branches"], r["fault"], r["delay"], r["system"]), []).append(r["kept"])
    print(f"{'scenario':16}{'branches':>9}{'fault':>8}{'delay':>6}  {'system':18}{'median':>8}{'mean':>7}{'worst 5%':>10}")
    for (sc, b, f, d, s), k in groups.items():
        print(f"{sc:16}{b!s:>9}{f:>8}{d:>6}  {s:18}{statistics.median(k):>8.0%}{statistics.mean(k):>7.0%}"
              f"{-p95([-x for x in k]):>10.0%}")
    ours = [r for r in rows if r["system"] == "statefs"]
    print(f"{len(rows)} runs. StateFS vs the injector's own prediction over {len(ours)} runs: "
          f"{sum(r['missed'] for r in ours)} objects missed, {sum(r['extra'] for r in ours)} undone needlessly")


def timing(a):
    """Alert = the coordinator's own timestamp. Heartbeat timeout 1 s, scans every 0.25 s."""
    rows, faults = [], ("tamper", "crash", "freeze", "revoke")
    for fault in faults:
        for seed in range(a.seeds):
            with LocalCluster(scan_interval=0.25, timeout=1.0) as cl:
                fs = cl.client()
                inj = Injector(cl, fs)
                w2_research.run(fs, branches=4)
                fs.checkpoint()
                victim = inj.live(f"tools/search_{seed % 4}")
                key = victim["id"] if fault == "tamper" else "tools"
                time.sleep(random.Random(seed).random() * 0.25)  # do not line up with the scan timer
                start, awake = time.time(), time.monotonic()
                if fault == "revoke":
                    alert = start  # the call itself is the alert
                    fs.revoke(victim["id"], b"replacement")
                else:
                    if fault == "tamper":
                        inj.tamper(victim["object"])
                    else:
                        getattr(inj, fault)("tools")
                    while not (alert := fs._coord("status")["detected"].get(key)):
                        time.sleep(0.005)
                    fs.heal()
                # macOS stops the monotonic clock during sleep, so a gap between the clocks means a bad sample.
                if abs((time.time() - start) - (time.monotonic() - awake)) > 0.05:
                    raise SystemExit("the machine slept or its clock changed during a run: start again")
                rows.append(dict(fault=fault, seed=seed, detect=round(alert - start, 4),
                                 recover=round(time.time() - alert, 4)))
    save(a.out or ROOT / "bench/out/recovery_timing.csv", rows)
    for fault in faults:
        for k in ("detect", "recover"):
            v = [r[k] for r in rows if r["fault"] == fault]
            print(f"{fault:8}{k:9} median {statistics.median(v):.3f} s   p95 {p95(v):.3f} s")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--timing", action="store_true")
    p.add_argument("--seeds", type=int, default=20)
    p.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    p.add_argument("--out")
    a = p.parse_args()
    timing(a) if a.timing else work_kept(a)
