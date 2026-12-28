# ADR 0007: Ordinary Spark as a baseline, on the same ranks

- Status: accepted
- Date: 29 December 2026

## Context

The baselines of the specification compare MDSpark with one driver on one host, and with drivers that do not synchronise. Neither answers the first question of a reader: why not use ordinary Spark, with one driver and executors on several hosts?

## Decision

`--engine spark` runs a job on Spark's standalone cluster manager, inside the ranks of an MDSpark job:

- Rank 0 runs the Spark master and the only Spark driver.
- Every other rank runs one worker with one executor. The executor gets the Spark cores and the heap that a driver of MDSpark would have there.
- The job uses the same workload code, reads the same dataset and writes the same files. In the run record, `engine` is `spark`.

So both engines run in the same containers, with the same limits, on the same hosts.

## What differs

- **Synchronisation:** Spark sends the state to the executors with every task and gathers the updates at its driver. MDSpark does this over MPI.
- **Memory:** an executor's container also holds the waiting rank and the Spark worker, two small JVMs. Its limit needs room for them.
- **The coordinator** needs more heap, because it is a Spark driver: 1 GiB by default, instead of 256 MiB.
- **Iterations:** the record has no times per iteration and executor, because only the Spark driver sees iterations.

## Consequences

- A run in which Spark loses an executor fails. Spark would replace it and finish, but the time would not be a fair measurement. MDSpark also fails when it loses a driver.
- Spark's fault tolerance and dynamic allocation are not part of the comparison. MDSpark has neither.
- Both engines use the workloads of this repository, not MLlib. The comparison is about the architecture, not about the best K-Means.
- The master and executors accept connections from the whole network of the job, without authentication. The network must be private to the job, as it is in mdspark-deploy.
