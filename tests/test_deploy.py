"""The demo, and separately started processes using the same commands as docker-compose.yml."""
import subprocess
import sys
from pathlib import Path

from apps import w2_research
from demo.serve import check
from statefs.cluster import LocalCluster

ROOT = Path(__file__).resolve().parent.parent


def test_demo_claims_hold():
    check(1)


def test_processes_started_by_hand(tmp_path):
    """Nodes listen on every interface and advertise a host name, as they do in containers or on other machines."""
    procs = []

    def start(module, *args, **kw):
        procs.append(subprocess.Popen([sys.executable, "-m", module, *args], cwd=ROOT, **kw))
        return procs[-1]
    try:
        store = str(tmp_path / "store")
        coord = start("statefs.coordinator", "--db", str(tmp_path / "meta.db"), "--store", store, "--host", "0.0.0.0",
                      stdout=subprocess.PIPE, text=True)
        addr = f"localhost:{int(coord.stdout.readline())}"
        for name in ("inference", "retrieval", "tools"):
            start("statefs.node", "--name", name, "--advertise", "localhost", "--coord", addr, "--store", store,
                  "--host", "0.0.0.0")
        out = subprocess.run([sys.executable, "-m", "apps", "w2", "--coord", addr], cwd=ROOT, capture_output=True,
                             text=True, timeout=60)
        assert out.returncode == 0, out.stderr
        with LocalCluster(timeout=5) as c:
            want = w2_research.run(c.client()).decode()
        assert out.stdout.split("\n")[:2] == [want, "checkpoint 1"]
    finally:
        for p in procs:
            p.kill()
            p.wait()
        procs[0].stdout.close()
