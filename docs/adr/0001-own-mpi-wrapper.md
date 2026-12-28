# ADR 0001: Own wrapper over the MPI C library, on JDK 25

- Status: accepted
- Date: 2026-12-28
- Changes: D6 (transport) and the open JDK item in the base specification. All other decisions of
  15 November 2026 stand.

## Context

D6 chose the Open MPI Java bindings. Open MPI removed them from its `main` branch in June 2026
(open-mpi/ompi pull request 13977) and lists the removal for version 6.0. They remain in 4.1 and
5.0, but building on them ties the framework to those versions and to a custom build with
`--enable-mpi-java`.

## Decision

`MpiTransport` calls the Open MPI C library through a small wrapper of our own (`MpiLibrary`),
written with the Java Foreign Function and Memory API. No C code and no `mpi.jar` are needed; a
packaged Open MPI is enough.

That API is final from JDK 22. The JDK is therefore 25, the long-term-support release that Spark 4.2
supports, instead of 17 or 21.

## Evidence

One laptop, JDK 25.0.5, Spark 4.2.0, Open MPI 4.1.6, all ranks on the same host:

- MPI and a SparkSession work in the same JVM, with the sum checked over 20 iterations.
- K-Means over two drivers gives the same centroids as the Python prototype, with a difference of 0.
- `MPI_Abort` ends every rank, and `mpirun` ends the job when one rank is killed.

## Consequences

- Any launcher that runs `mpirun` in the container can start a job, which includes the Kubeflow MPI
  Operator and Volcano. This has not been run on a cluster yet.
- The wrapper uses Open MPI's exported symbols for `MPI_COMM_WORLD` and the data types. MPICH uses
  another binary interface and is rejected at startup.
- Every JVM needs `--enable-native-access=ALL-UNNAMED` (see `bin/jvm.options`).
- Only the thread that created the transport may call it.

## Still to check

- Open MPI 5.0.x, the version in the specification.
- `mpirun` across containers, and an Allreduce of 1,000,000 doubles there (spec §4.7).
