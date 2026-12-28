#!/usr/bin/env python3
"""Write the expected FedAvg results of the tests. Needs NumPy; run from the root of the repository.

The algorithm is written here a second time, without Spark, so that the tests do not compare the
framework with itself. The prototype cannot be the reference: its FedAvg trains logistic regression
with L-BFGS, and weights K-Means centroids by rows instead of points per cluster.
"""
import json
import pathlib

import numpy as np

DRIVERS, ROUNDS, LOCAL_STEPS = 4, 4, 3
LR, MIN_LR, REG = 0.5, 1e-4, 0.01
PARITY = pathlib.Path("mdspark-examples/src/test/resources/parity")


def write(workload, state, objectives, **params):
    result = {
        "source": "bin/fedavg-reference.py",
        "drivers": DRIVERS,
        "rounds": ROUNDS,
        "local_steps": LOCAL_STEPS,
        **params,
        "objectives": objectives,
        "final_state": state.ravel().tolist(),
    }
    (PARITY / workload / "expected-fedavg.json").write_text(json.dumps(result, indent=1) + "\n")


def kmeans():
    points = np.loadtxt(PARITY / "kmeans/points.csv", delimiter=",")
    centroids = np.loadtxt(PARITY / "kmeans/initial.csv", delimiter=",")
    objectives = []
    for _ in range(ROUNDS):
        distances = ((points[:, None] - centroids) ** 2).sum(axis=2)
        objectives.append(distances.min(axis=1).sum())
        models, counts = [], []
        for driver in range(DRIVERS):
            own, model = points[driver::DRIVERS], centroids.copy()
            for _ in range(LOCAL_STEPS):
                nearest = ((own[:, None] - model) ** 2).sum(axis=2).argmin(axis=1)
                for c in range(len(model)):
                    if (nearest == c).any():
                        model[c] = own[nearest == c].mean(axis=0)
            models.append(model)
            counts.append(np.bincount(nearest, minlength=len(model)))
        for c in range(len(centroids)):
            weights = [count[c] for count in counts]
            if sum(weights):
                centroids[c] = np.average([model[c] for model in models], axis=0, weights=weights)
    write("kmeans", centroids, objectives)


def logreg():
    data = np.loadtxt(PARITY / "logreg/points.csv", delimiter=",")
    x, y = data[:, :-1], data[:, -1]
    x = np.column_stack([(x - x.mean(axis=0)) / x.std(axis=0), np.ones(len(x))])
    penalty = np.append(np.full(x.shape[1] - 1, REG), 0.0)  # not on the intercept
    state = np.zeros(x.shape[1])
    objectives = []
    for step in range(ROUNDS):
        rate = MIN_LR + 0.5 * (LR - MIN_LR) * (1 + np.cos(np.pi * step / ROUNDS))
        p = 1 / (1 + np.exp(-x @ state))
        objectives.append(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))
        models, rows = [], []
        for driver in range(DRIVERS):
            own_x, own_y, model = x[driver::DRIVERS], y[driver::DRIVERS], state.copy()
            for _ in range(LOCAL_STEPS):
                error = 1 / (1 + np.exp(-own_x @ model)) - own_y
                model = model - rate * (own_x.T @ error / len(own_y) + penalty * model)
            models.append(model)
            rows.append(len(own_y))
        state = np.average(models, axis=0, weights=rows)
    write("logreg", state, objectives, lr=LR, reg=REG)


kmeans()
logreg()
