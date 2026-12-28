#!/usr/bin/env python3
"""Compare a run's final centroids with the prototype's: check-parity.py EXPECTED MANIFEST"""
import json
import sys

expected, actual = (json.load(open(path)) for path in sys.argv[1:3])
centroids = [value for row in expected["centroids"] for value in row]
state = actual["final_state"]
if len(state) != len(centroids):
    sys.exit(f"expected {len(centroids)} values, got {len(state)}")
error = max(abs(a - b) / max(1.0, abs(a)) for a, b in zip(centroids, state))
print(f"largest relative difference: {error:.3g}")
sys.exit(error > 1e-6)
