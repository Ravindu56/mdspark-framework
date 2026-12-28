# ADR 0006: The drivers are sized before launch, by a command of its own

- Status: accepted
- Date: 2026-12-28
- Adds to: decision D14 (upper bound plus 10%, static fallback).

## Context

The base specification lets the coordinator ask the predictor and then start the drivers. But Docker
and Kubernetes set a container's limits when they create it, and the coordinator starts only after
its drivers exist. It also should not hold the rights to create containers.

## Decision

- **`allocate` is a separate command** in the coordinator image. It runs without MPI, prints the
  limits as JSON, and the deployment creates the drivers with them. The run gets the same file
  (`--allocation`) and copies the source, the reason and the predictor's answer into its record.
- **One question per job, equal limits for all drivers.** Their partitions are equal in size, so the
  predictor would get the same profile for each.
- **CPU and memory are the upper bounds plus 10%,** rounded up to 0.1 CPU and 64 MiB, and at least
  1 CPU and 1024 MiB.
- **The heap is the memory limit minus 512 MiB.** In runs with 1 GB of data, a driver used about
  350 MiB outside the heap it was allowed.
- **Static limits are used** for `out_of_range`, `unsupported`, no answer within 2 s, and an answer
  that breaks the contract. The reason is recorded.
- **A job that does not fit is refused** with the shortfall and exit code 3. It is not shrunk,
  because less memory than predicted can end the job.

## Consequences

- The Spark cores are an input (`--cores`), as contract C1 asks for them. Choosing the cores, or the
  number of drivers, would need several questions per job. That is left for later.
- `allocate` reads the whole dataset once to count its rows.
- The JVM picks the serial garbage collector below 2 CPUs. A predicted limit below 2 can therefore
  change the collector, and the driver then differs from the runs that trained the model.
- A CPU demand that was measured under a limit cannot exceed this limit. The training runs need
  generous CPU limits, or the predictor only learns the limits.
