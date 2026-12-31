#!/bin/sh
# Runs the whole suite as independent parallel parts. Exits non-zero if any part fails.
cd "$(dirname "$0")" || exit 1
PY=${PY:-.venv/bin/python}
out=$(mktemp -d); pids=""
part() { name=$1; shift; "$PY" -m pytest -q --tb=short -p no:cacheprovider "$@" >"$out/$name" 2>&1 & pids="$pids $!"; }
part graph tests/test_graph.py
part kv tests/test_kv.py
part checkpoint tests/test_checkpoint.py
part recovery tests/test_recovery.py
part deploy tests/test_deploy.py
part kvfaults tests/test_workloads.py -k "random_kv"
part baselines tests/test_workloads.py -k "baseline"
part workloads tests/test_workloads.py -k "not random_kv and not baseline"
for k in 0 1 2 3; do
  ids=$(i=$k; while [ $i -lt 100 ]; do echo "tests/test_random_faults.py::test_random_faults[$i]"; i=$((i + 4)); done)
  part "faults$k" $ids
done
fail=0; for p in $pids; do wait "$p" || fail=1; done
for f in "$out"/*; do echo "== $(basename "$f")"; if [ $fail = 0 ]; then tail -n 1 "$f"; else tail -n 40 "$f"; fi; done
rm -r "$out"; exit $fail
