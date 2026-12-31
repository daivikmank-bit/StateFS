#!/bin/sh
# Runs StateFS under Docker Compose and kills a node in the middle of a run. Needs Docker on a Linux host
# (or inside its VM) and sudo, because a container only restarts by itself if its process dies.
# Removes the containers and volumes of this project when it finishes.
set -eu
cd "$(dirname "$0")/.."
dc="docker compose --progress quiet -p statefs-test"
out=$(mktemp)
trap '$dc --profile app down -v --remove-orphans >/dev/null 2>&1; rm -f "$out"' EXIT
$dc --profile app build -q
$dc up -d coordinator inference retrieval tools

# The faulty run goes first: afterwards the store would hold identical bytes, and nothing would be lost.
$dc run --rm -T app python -m apps w2 --coord coordinator:7000 --delay 0.5 > "$out" &
app=$!
sleep 5  # the searches are done, and their results are not in a checkpoint
sudo kill -9 "$(docker inspect -f '{{.State.Pid}}' "$($dc ps -q tools)")"
wait $app
echo "with a crash:"; cat "$out"
clean=$($dc run --rm -T app)
echo "without:"; echo "$clean"

[ "$(echo "$clean" | head -n 1)" = "$(head -n 1 "$out")" ] || { echo "FAILED: different answer"; exit 1; }
steps=$(sed -n 's/.*steps run //p' "$out")
[ "$steps" -gt 13 ] || { echo "FAILED: the lost steps were not re-run"; exit 1; }
echo "ok: same answer after a node was killed, with $((steps - 13)) steps re-run"
