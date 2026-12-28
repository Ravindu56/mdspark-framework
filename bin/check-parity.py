#!/usr/bin/env python3
"""Compare a run's final model with the prototype's: check-parity.py EXPECTED MANIFEST [CASE]"""
import json
import sys

expected, actual = (json.load(open(path)) for path in sys.argv[1:3])
if len(sys.argv) > 3:
    expected = expected["cases"][int(sys.argv[3])]
expected = expected["final_state"]
state = actual["final_state"]
if len(state) != len(expected):
    sys.exit(f"expected {len(expected)} values, got {len(state)}")
error = max(abs(a - b) / max(1.0, abs(a)) for a, b in zip(expected, state))
print(f"largest relative difference: {error:.3g}")
sys.exit(error > 1e-6)
