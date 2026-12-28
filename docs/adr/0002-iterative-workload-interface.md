# ADR 0002: Workloads exchange additive updates

- Status: accepted
- Date: 2026-12-28
- Changes: the `IterativeWorkload` and `SyncStrategy` sketches in spec §4.1.

## Context

The sketch gives a workload `localStep` and `converged`, and leaves open how local results become the
global state. It also places a trait that uses Spark's `DataFrame` in `mdspark-api`, which is meant
to have no Spark dependency.

## Decision

- Each driver returns a flat array that can be summed. The workload computes the next state from the
  global sum. For K-Means the array holds coordinate sums, counts and the sum of squares. For
  logistic regression it holds the gradient sum, the loss sum and the row count.
- Before training, drivers can share summed statistics. Logistic regression uses them to standardise
  features with the global mean and deviation.
- The next step may depend on the iteration number, which a learning-rate schedule needs.
- A workload names one of two stop rules: the size of the last step, or the change of the objective.
  The framework applies the rule.
- Only the coordinator computes the next state and the stop decision, and broadcasts both. All ranks
  therefore hold the same bits and stop together.
- The trait lives in `mdspark-core`, so `mdspark-api` stays free of Spark.

## Evidence

K-Means and logistic regression both use the interface and match the Python prototype within 1e-9,
including an early stop.

## Consequences

- The result equals that of one driver, up to floating-point rounding, however the rows are divided.
- The prototype averages the gradients of its ranks without weights. The two agree when partitions
  have equal row counts, and differ slightly otherwise. Parity runs need equal partitions.
- An update carries the loss of the state it was computed at. This saves the prototype's second pass
  over the data in each epoch. After convergence, logistic regression needs one more iteration to
  see it, and that iteration takes no step. Compare time per iteration with this in mind.
- The prototype's Allreduce mode has no intercept. Ours fits one by default; parity runs use
  `--intercept false`.
- FedAvg can use the same transport, because a row-weighted average is also a sum. It still needs a
  local training method, which this interface does not have. The asynchronous parameter server has no
  global sum and needs its own loop.
