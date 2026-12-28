# ADR 0002: Workloads exchange additive updates

- Status: proposed
- Date: 2026-12-28
- Changes: the `IterativeWorkload` sketch in spec §4.1.

## Context

The sketch gives a workload `localStep` and `converged`, and leaves open how local results become the
global state. It also places a trait that uses Spark's `DataFrame` in `mdspark-api`, which is meant
to have no Spark dependency.

## Decision

- Each driver returns a flat array that can be summed. For K-Means it holds the coordinate sums, the
  counts and the sum of squares. The workload computes the next state from the global sum.
- The result is then the same as on one driver, up to floating-point rounding, however the rows are
  divided. Averaging centroids would weight a small partition like a large one.
- The trait lives in `mdspark-core`, so `mdspark-api` stays free of Spark.
- Only the coordinator computes the next state, and broadcasts it. All ranks therefore hold the same
  bits and take the same stop decision.

## Consequences

FedAvg does not fit this interface, because it averages models. It needs its own method when it is
added.
