#!/usr/bin/env bash
# Runs every workload over MPI with two drivers and compares the results with the prototype's.
# Usage: bin/parity-run.sh [OUTPUT_DIR]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
data=mdspark-examples/src/test/resources/parity
out="${1:-results/parity}"

run() { # name, then the options of the run
  local name="$1"; shift
  timeout 180 mpirun --bind-to none --oversubscribe -np 3 bin/mdspark-rank run \
    --output "$out/$name" --shared "$out/$name/shared" "$@"
}

for topology in star ring tree native; do
  run "kmeans-$topology" --workload kmeans --topology "$topology" --k 3 --max-iter 10 \
    --input $data/kmeans/points.csv --initial $data/kmeans/initial.csv
  python3 bin/check-parity.py $data/kmeans/expected.json "$out/kmeans-$topology/run_manifest.json"
  # Case 1 of the fixture, which stops early.
  run "logreg-$topology" --workload logreg --topology "$topology" --intercept false \
    --lr 0.5 --max-iter 40 --tol 0.001 --input $data/logreg/points.csv
  python3 bin/check-parity.py $data/logreg/expected.json "$out/logreg-$topology/run_manifest.json" 1
done

# The baseline: one Spark driver with two executors.
run kmeans-spark --engine spark --workload kmeans --k 3 --max-iter 10 \
  --input $data/kmeans/points.csv --initial $data/kmeans/initial.csv
python3 bin/check-parity.py $data/kmeans/expected.json "$out/kmeans-spark/run_manifest.json"
run logreg-spark --engine spark --workload logreg --intercept false \
  --lr 0.5 --max-iter 40 --tol 0.001 --input $data/logreg/points.csv
python3 bin/check-parity.py $data/logreg/expected.json "$out/logreg-spark/run_manifest.json" 1

for engine in mdspark spark; do
  run "wordcount-$engine" --engine "$engine" --workload wordcount --input $data/wordcount/text.txt
  cmp $data/wordcount/expected.tsv "$out/wordcount-$engine/wordcount_result.tsv"
done
echo "word counts are identical"
