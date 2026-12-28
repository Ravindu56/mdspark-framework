#!/usr/bin/env bash
# Tests an image with a coordinator and 4 drivers, each in its own container on this host:
#   docker/test-cluster.sh TAG [results|failures]
# Checks every Allreduce topology, all workloads against known results, that a job ends
# with an error when a driver is killed or exceeds its memory limit, and the run records.
# Without a part it runs both, one after the other. Parts use separate containers, so they can also
# run at the same time (about 5 GB of memory).
# PYTHON names an interpreter with the packages in bin/check-contracts-requirements.txt.
set -euo pipefail
export TAG="${1:?usage: docker/test-cluster.sh TAG [results|failures]}" DRIVERS=4
part="${2:-}"
case "$part" in
  results | failures) ;;
  "") "$0" "$TAG" results; exec "$0" "$TAG" failures ;;
  *) echo "unknown part '$part'" >&2; exit 2 ;;
esac
export COMPOSE_PROJECT_NAME="mdspark-test-$part"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
data=mdspark-examples/src/test/resources/parity

work="$(mktemp -d)" # readable only by this user, so the key inside may be world-readable
export KEY_DIR="$work/key"
DRIVER_HOSTS="$(for i in $(seq "$DRIVERS"); do printf '%s-driver-%s\n' "$COMPOSE_PROJECT_NAME" "$i"; done | paste -sd,)"
export DRIVER_HOSTS
compose() { docker compose --progress quiet -f docker/compose.test.yml "$@"; }
cleanup() { compose --profile job down --volumes --timeout 1 || true; rm -rf "$work"; }
trap cleanup EXIT

mkdir "$KEY_DIR"
ssh-keygen -q -t ed25519 -N '' -C mdspark-test -f "$KEY_DIR/id"
chmod 644 "$KEY_DIR/id"
compose up -d driver

job() { timeout 180 docker compose --progress quiet -f docker/compose.test.yml \
  run --rm -T coordinator "$@" < /dev/null; }
result() { job cat "/data/results/$1"; }

check_records() { # expected outcome, number of runs
  echo "== run records"
  job sh -c 'cat /data/results/*/runs.jsonl' > "$work/runs.jsonl"
  "${PYTHON:-python3}" bin/check-contracts.py "$work/runs.jsonl"
  "${PYTHON:-python3}" - "$work/runs.jsonl" "$@" <<'PY'
import json
import sys

runs = [json.loads(line) for line in open(sys.argv[1])]
outcomes = [run["outcome"] for run in runs]
assert outcomes == [sys.argv[2]] * int(sys.argv[3]), outcomes
for run in runs:
    if run["outcome"] == "failed":
        print("recorded:", run["error"])
        continue
    assert len(run["drivers"]) == 4
    for driver in run["drivers"]:
        assert driver["enforced"] == driver["requested"] == {"cpu": 2, "memory_mib": 1024}, driver
        assert driver["usage"]["memory_mib_peak"] > 50, driver
PY
}

check_results() {
  echo "== Allreduce of 1000000 values"
  job coordinator bench --values 1000000

  for topology in star ring tree native; do
    echo "== $topology"
    job coordinator run --workload kmeans --topology "$topology" --k 3 --max-iter 10 \
      --input /data/input/kmeans/points.csv --initial /data/input/kmeans/initial.csv \
      --output "/data/results/kmeans-$topology"
    result "kmeans-$topology/run_manifest.json" > "$work/manifest.json"
    python3 bin/check-parity.py $data/kmeans/expected.json "$work/manifest.json"
    job coordinator run --workload logreg --topology "$topology" --intercept false \
      --lr 0.5 --max-iter 40 --tol 0.001 --input /data/input/logreg/points.csv \
      --output "/data/results/logreg-$topology"
    result "logreg-$topology/run_manifest.json" > "$work/manifest.json"
    python3 bin/check-parity.py $data/logreg/expected.json "$work/manifest.json" 1
  done

  echo "== fedavg"
  job coordinator run --workload kmeans --sync fedavg --local-steps 3 --k 3 --max-iter 4 --tol 0 \
    --input /data/input/kmeans/points.csv --initial /data/input/kmeans/initial.csv \
    --output /data/results/kmeans-fedavg
  result kmeans-fedavg/run_manifest.json > "$work/manifest.json"
  python3 bin/check-parity.py $data/kmeans/expected-fedavg.json "$work/manifest.json"
  job coordinator run --workload logreg --sync fedavg --local-steps 3 --lr 0.5 --max-iter 4 --tol 0 \
    --input /data/input/logreg/points.csv --output /data/results/logreg-fedavg
  result logreg-fedavg/run_manifest.json > "$work/manifest.json"
  python3 bin/check-parity.py $data/logreg/expected-fedavg.json "$work/manifest.json"

  echo "== no synchronisation"
  job coordinator run --workload kmeans --sync none --k 3 --max-iter 10 \
    --input /data/input/kmeans/points.csv --initial /data/input/kmeans/initial.csv \
    --output /data/results/kmeans-none

  # Bound 0 must give the model of Allreduce. With bound 2 the model depends on the timing.
  for bound in 0 2; do
    echo "== parameter server, staleness bound $bound"
    job coordinator run --workload kmeans --sync parameter-server --staleness-bound "$bound" --k 3 \
      --max-iter 10 --input /data/input/kmeans/points.csv \
      --initial /data/input/kmeans/initial.csv --output "/data/results/kmeans-ps-$bound"
    result "kmeans-ps-$bound/run_manifest.json" > "$work/kmeans-ps-$bound.json"
    job coordinator run --workload logreg --sync parameter-server --staleness-bound "$bound" \
      --intercept false --lr 0.5 --max-iter 40 --tol 0.001 \
      --input /data/input/logreg/points.csv --output "/data/results/logreg-ps-$bound"
    result "logreg-ps-$bound/run_manifest.json" > "$work/logreg-ps-$bound.json"
  done
  python3 bin/check-parity.py $data/kmeans/expected.json "$work/kmeans-ps-0.json"
  python3 bin/check-parity.py $data/logreg/expected.json "$work/logreg-ps-0.json" 1
  python3 - "$work" <<'PY'
import json
import sys

for workload, limit in ("kmeans", 0.01), ("logreg", 0.05):
    exact, stale = (
        json.load(open(f"{sys.argv[1]}/{workload}-ps-{bound}.json"))["final_objective"]
        for bound in (0, 2)
    )
    print(f"{workload}: objective {exact:.6g} with bound 0, {stale:.6g} with bound 2")
    assert abs(stale / exact - 1) < limit
PY

  echo "== wordcount"
  job coordinator run --workload wordcount --input /data/input/wordcount/text.txt \
    --output /data/results/wordcount
  result wordcount/wordcount_result.tsv | cmp - $data/wordcount/expected.tsv
  echo "word counts are identical"

  echo "== baseline: one Spark driver and 4 executors"
  COORDINATOR_HEAP=512m job coordinator run --engine spark --workload kmeans --k 3 --max-iter 10 \
    --input /data/input/kmeans/points.csv --initial /data/input/kmeans/initial.csv \
    --output /data/results/kmeans-spark
  result kmeans-spark/run_manifest.json > "$work/manifest.json"
  python3 bin/check-parity.py $data/kmeans/expected.json "$work/manifest.json"
  COORDINATOR_HEAP=512m job coordinator run --engine spark --workload wordcount \
    --input /data/input/wordcount/text.txt --output /data/results/wordcount-spark
  result wordcount-spark/wordcount_result.tsv | cmp - $data/wordcount/expected.tsv

  echo "== allocation without a predictor"
  job allocate --workload wordcount --input /data/input/wordcount/text.txt --drivers 4 --cores 2 \
    --predictor http://localhost:8000 --fallback-cpu 2 --fallback-memory-mib 1024 \
    > "$work/allocation.json"
  # The coordinator reads the file from storage, as it would on a cluster.
  docker compose --progress quiet -f docker/compose.test.yml run --rm -T coordinator \
    sh -c 'cat > /data/results/allocation.json' < "$work/allocation.json"
  job coordinator run --workload wordcount --input /data/input/wordcount/text.txt \
    --allocation /data/results/allocation.json --output /data/results/wordcount-allocated
  result wordcount-allocated/runs.jsonl | python3 -c '
import json, sys
allocation = json.load(sys.stdin)["allocation"]
print(allocation)
assert (allocation["mode"], allocation["source"]) == ("predicted", "fallback")
assert "not reachable" in allocation["reason"]'
  check_records succeeded 19
}

endless() { # name
  job coordinator run --workload kmeans --k 3 --max-iter 100000000 --tol 0 \
    --input /data/input/kmeans/points.csv --output "/data/results/$1" > "$work/$1.log" 2>&1
}
expect_failure() { # name, exit code, seconds
  # timeout ends a hanging job with 124.
  if [ "$2" = 0 ] || [ "$2" = 124 ]; then
    cat "$work/$1.log"; echo "expected an error, got exit code $2"; return 1
  fi
  echo "the job ended with exit code $2 after $3 s"
}

check_failures() {
  echo "== killed-driver"
  endless killed-driver & pid=$!
  for _ in $(seq 60); do
    [ "$(grep -c 'cores=' "$work/killed-driver.log")" = "$DRIVERS" ] && break
    sleep 1
  done
  sleep 5
  kill -0 "$pid" || { cat "$work/killed-driver.log"; echo "the job ended before the drill"; exit 1; }
  SECONDS=0 status=0
  docker kill "$COMPOSE_PROJECT_NAME-driver-2" > /dev/null
  wait "$pid" || status=$?
  expect_failure killed-driver "$status" "$SECONDS"

  if grep -q 'mpirun returned 0' "$work/killed-driver.log"; then
    echo "(mpirun itself had returned 0)"
  fi

  echo "== memory-limit"
  DRIVER_MEMORY_MIB=200 compose up -d driver
  SECONDS=0 status=0
  endless memory-limit || status=$?
  expect_failure memory-limit "$status" "$SECONDS"
  kills=0
  for i in $(seq "$DRIVERS"); do # cgroup v2, then v1
    count="$(docker exec "$COMPOSE_PROJECT_NAME-driver-$i" sh -c \
      'cat /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory/memory.oom_control 2>/dev/null || true' \
      | awk '$1 == "oom_kill" { print $2 }')"
    kills=$((kills + count))
  done
  [ "$kills" -gt 0 ] || { cat "$work/memory-limit.log"; echo "no driver hit its limit"; exit 1; }
  echo "the kernel stopped a driver that exceeded its limit"

  check_records failed 2
}

"check_$part"
echo "all checks of the $part passed"
