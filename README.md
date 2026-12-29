# StateFS

Dependency-aware selective rollback for LLM agent state. When state is lost, corrupted or declared bad, StateFS works out what else is affected, undoes only that, and re-runs it. The design and current status are in [imp_plan.md](imp_plan.md).

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
./run_tests.sh                          # whole suite, about 30 s
.venv/bin/python bench/kv_crossover.py  # tiny random model: checks the harness only
```

```python
from statefs.cluster import LocalCluster

with LocalCluster() as cluster:         # a coordinator and three nodes, as local processes
    fs = cluster.client()

    @fs.step(effect="pure")
    def shout(s, src, dst):
        s.put(dst, s.get(src).upper())

    fs.ingest("docs/a", b"hello")
    shout("docs/a", "answers/a")
    fs.checkpoint()
    print(fs.read("answers/a"))
```
