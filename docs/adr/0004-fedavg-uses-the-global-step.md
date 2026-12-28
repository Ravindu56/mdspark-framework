# ADR 0004: FedAvg reuses the workload's global step

- Status: accepted
- Date: 2026-12-28
- Adds to: ADR 0002, which left FedAvg's local training method open.

## Context

In FedAvg each driver trains alone for some steps, and then the models are averaged. ADR 0002 noted
that `IterativeWorkload` has no method for local training. The prototype has a separate FedAvg
program per workload. Its logistic regression trains locally with L-BFGS, while its Allreduce mode
uses gradient descent.

## Decision

- **A local step is the global step on local rows.** A driver calls `nextState` with its own update
  instead of the sum of all updates. Workloads need no second training method.
- **A model travels as an additive update**, already multiplied by its weights. Any Allreduce
  topology can add these up, and a message is as long as in Allreduce mode.
- **The workload chooses the weights.** Logistic regression weighs a model by the driver's rows.
  K-Means weighs each centroid by the points it was computed from.
- **An iteration is one round:** the local steps and one average. The learning rate stays the same
  within a round.
- The objective of a round belongs to the global state at its start, as in Allreduce mode.

## Evidence

- With one local step, FedAvg gives the same model as Allreduce, also when the partitions are uneven
  or a cluster is empty.
- On one driver, 2 rounds of 3 steps equal 6 iterations of Allreduce (K-Means).
- With 4 drivers and 3 local steps, both workloads match `bin/fedavg-reference.py`, a separate
  implementation in NumPy, in all four topologies.

## Consequences

- A comparison of FedAvg with Allreduce shows the effect of synchronising less often. The training
  method is the same in both.
- With more than one local step, the model depends on the number of drivers and on how the rows are
  divided.
- **Results are not comparable with the prototype's FedAvg.** Its logistic regression uses another
  solver, and it weighs whole K-Means models by rows. It also matches clusters between drivers
  before averaging. We do not, because all drivers start a round from the same centroids.
- Compare runs by time or by total local steps, not by iterations alone: a round computes as much as
  that many Allreduce iterations.
