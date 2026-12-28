# ADR 0005: The parameter server keeps the latest update of every driver

- Status: accepted
- Date: 2026-12-28
- Adds to: ADR 0002 and decision D9 (the server runs in the coordinator).

## Context

The specification asks for a parameter server without a barrier, limited by a staleness bound. It
leaves open what the server does with an update and how the bound works. The prototype averages
models: it mixes each arriving model into the global one, with a weight that falls with staleness.
That needs a server learning rate, and the result depends on the order of arrival.

## Decision

- **The server keeps one update per driver, the latest.** Each step uses their sum, so every row
  counts once, although some updates belong to an older state. This uses the workloads' existing
  `nextState`, as the other modes do.
- **The bound counts rounds.** A driver waits if it has finished more than `s` rounds more than the
  slowest driver. With `s = 0` all drivers go on together.
- **The first step waits for all drivers,** so that the model never misses rows.
- **A step from part of the drivers can be smaller** (`partialStep`). For logistic regression it is
  scaled by the share of drivers with a new update, so a round adds up to one learning rate.
  K-Means takes full steps, because its new state is a mean and not a step in a direction.
- **The stop rule is applied once per round that all drivers have finished.** On convergence each
  driver stops at its next contact with the server.
- `Transport` gets one new call, `receiveAny`. Over MPI it is `MPI_Recv` from any source.

## Evidence

- With `s = 0` the model has the same bits as with Allreduce (star), for both workloads, also with
  an early stop and uneven partitions.
- With `s = 3`, K-Means finds the same clusters, and logistic regression reaches the same optimum.
- With one slow driver and a high bound, the other drivers finish without waiting for it.

## Consequences

- With `s > 0` a run is not reproducible bit by bit, because the order of arrival matters. Use
  repetitions, also for the quality of the model.
- Before convergence the loss can be lower or higher than with Allreduce after the same rounds.
- Results are not comparable with the prototype's asynchronous mode.
- All traffic passes through the coordinator, so it can become a bottleneck with many drivers. Its
  memory holds one update per driver.
- In the run records, a driver's iterations are its own rounds, and `barrier_wait_ms` is the time for
  which the bound held it back. Drivers can have different numbers of iterations.
- `result.iterations` counts the rounds that all drivers finished.
