# mdspark-framework

JVM-native multi-driver execution framework for Apache Spark: a root coordinator, N independent Spark drivers, per-iteration cross-driver model synchronization, and workload-aware CPU and memory allocation.

> **Status: M3 and M4 in progress.** K-Means, logistic regression and WordCount run over MPI, also in containers, and match the Python prototype ([Multi-diver-spark-architecture-prototype](https://github.com/Ravindu56/Multi-diver-spark-architecture-prototype)). See [Not built yet](#not-built-yet) for the rest.

## Quick start

Needs JDK 25, sbt and Open MPI (on Ubuntu: `apt install openmpi-bin`).

```bash
sbt test    # unit tests, and whole jobs with every rank in one JVM
sbt stage   # collects the runtime JARs in target/stage/lib
data=mdspark-examples/src/test/resources/parity
mpirun --bind-to none --oversubscribe -np 3 bin/mdspark-rank run \
  --workload kmeans --input $data/kmeans/points.csv --k 3 --output results/demo
```

Rank 0 is the coordinator and the other ranks are drivers, so `-np 3` gives two drivers. Each run writes `run_manifest.json` and one metrics CSV per rank; WordCount also writes `wordcount_result.tsv`. `SPARK_DRIVER_MEMORY` sets a driver's heap, `MDSPARK_COORDINATOR_MEMORY` the coordinator's, `SLOTS_OVERRIDE` its Spark cores, and `MPJ_SHARED_STORAGE` the folder that all ranks can read. Run `bin/mdspark-rank` without arguments for all options.

### Synchronisation

By default the drivers share every step (`--sync allreduce`). With `--sync fedavg --local-steps 5` each driver takes 5 steps on its own rows before the models are averaged, so an iteration in the results is one round of 5 steps. Both work with every `--topology`.

With `--sync parameter-server --staleness-bound 1` a driver does not wait for the others, unless it is more than one round ahead of the slowest one. This helps when some drivers are slower than others. Results then differ slightly from run to run.

`--sync none` is baseline B2: the drivers train alone, and their models are averaged once at the end. They still share the start state and the feature scaling.

Read [ADR 0004](docs/adr/0004-fedavg-uses-the-global-step.md) and [ADR 0005](docs/adr/0005-parameter-server.md) before you compare the modes.

### The Spark baseline

`--engine spark` runs the same workload on ordinary Spark: rank 0 is the only Spark driver, and every other rank hosts one executor with the cores and heap of an MDSpark driver. [ADR 0007](docs/adr/0007-spark-baseline.md) explains what the comparison shows.

### In containers

```bash
sbt stage
tag="$(STAGE=0 docker/build.sh | tail -1)"   # builds from a clean checkout only
docker/test-cluster.sh "$tag"                # a coordinator and 4 drivers on this host
```

[mdspark-deploy](https://github.com/Ravindu56/mdspark-deploy) has the stacks for real use, and the [container interface](mdspark-api/contracts/runtime/v1/images.md) describes the images.

### Run records

Every run, successful or not, adds one line to `runs.jsonl` in its output folder ([contract C3](mdspark-api/contracts/metrics/v1/run-record.schema.json)): versions, dataset, limits, usage per driver and times per iteration. Limits and usage are measured in containers only. Use `--experiment`, `--repetition` and `--pilot` to label a run.

### Limits of the drivers

`bin/mdspark-rank allocate` asks the predictor for the CPU and memory limits of each driver before launch, and falls back to static limits ([ADR 0006](docs/adr/0006-allocation-before-launch.md)).

## Not built yet

- Checkpoints, the job file (C2) and the metrics endpoint (C4) of the [contract drafts](mdspark-api/contracts/README.md)
- A trained model in the predictor. Until then, `allocate` gives the static limits.
- `mdspark-operator`
- Published images. Everything so far was run on one host.

## Where this repo fits

MDSpark is split across three repositories that meet only through versioned contracts (spec §3):

| Repository | Role |
| --- | --- |
| **mdspark-framework** (this repo) | Coordinator, driver runtime, sync strategies, allocator, CLI, contracts, Kubernetes operator |
| [mdspark-predictor](https://github.com/Ravindu56/mdspark-predictor) | Python service that predicts per-driver CPU and memory demand |
| [mdspark-deploy](https://github.com/Ravindu56/mdspark-deploy) | Docker/Swarm stacks, Kubernetes Helm chart, experiment runner |

This repo is also the **source of truth for every cross-repo contract** (`mdspark-api/contracts/`): the predictor API (C1), job specification (C2), run-record schema (C3), runtime metrics (C4) and container interface (C5).

![System overview](docs/specs/images/system-overview.png)

## Planned modules

| Module | Responsibility |
| --- | --- |
| `mdspark-api` | Contracts, domain types and SPI traits (`IterativeWorkload`, `SyncStrategy`, `Transport`) |
| `mdspark-core` | Coordinator, driver lifecycle, partitioning, checkpoint/restore |
| `mdspark-sync` | Synchronous Allreduce (star, ring, tree), async parameter server, FedAvg; Open MPI, in-memory and gRPC transports |
| `mdspark-allocator` | Predictor client, predicted per-driver CPU/memory (upper bound + 10%), static fallback |
| `mdspark-metrics` | Per-iteration timing, resource sampling, JSON Lines run records, Prometheus endpoint |
| `mdspark-cli` | Single entry point: `mdspark run \| bench \| validate \| inspect` |
| `mdspark-examples` | WordCount, K-Means, logistic regression |
| `mdspark-operator` | Kubernetes operator for `MultiDriverJob` (extension track) |

## Platform

| Component | Choice |
| --- | --- |
| Language | Scala 2.13 (Java for the operator) |
| Spark | 4.2.0 |
| JDK | 25 |
| Build | sbt, one multi-project build and one version |
| Cross-driver transport | Own wrapper over the Open MPI C library (`mpirun`); gRPC as last-resort fallback |

The wrapper calls `libmpi` directly, so no special Open MPI build is needed ([ADR 0001](docs/adr/0001-own-mpi-wrapper.md)). It is tested with 4.1.6 on a host and 5.0.7 in containers.

## Roadmap

| Milestone | Scope |
| --- | --- |
| M0 Bootstrap | Builds, CI, module skeletons, contracts v1 draft, ADRs, Open MPI spike |
| M1 Core on one host | Coordinator, drivers, synchronous Allreduce, parity with the prototype |
| M2 Containerized | Images and compose stack (with mdspark-deploy) |
| M3 Multi-host Swarm | Cross-host scaling on 2–3 physical hosts |
| M4 Prediction + allocation | Predictor-driven allocator (with mdspark-predictor) |
| M5 Full evaluation | Complete experiment grid for EC6070 |
| M6 Kubernetes extension | Operator, Volcano gang scheduling, Helm chart |

## Documentation

- [Base specification](docs/specs/mdspark-base-spec.md): architecture, contracts, module design, evaluation plan, milestones and the 16 settled decisions.
- `docs/adr/`: architecture decision records (0001 to 0006 so far).

## Contributing

`main` is protected. Use short-lived `feat/`, `fix/` or `exp/` branches, Conventional Commits, and get a review from the other team member before merging. A contract change goes in its own PR, followed by pin updates in the predictor and deploy repos.

## Project

EC6070 research project, *Resource Analysis and Optimization for Big Data Analytics in Cloud Environments*, Department of Computer Engineering, Faculty of Engineering, University of Jaffna.

- Students: Dayarathna D.D.R.N. (2022E033), Lawanya M.A.S. (2022E090)
- Supervisor: Dr. J. Jananie
- Architectural reference: Saleh et al., "MPJ-SPARK Integration-Based Technique to Enhance Big Data Analytics in High Performance Computing Environments," *IEEE Access*, 2025.

## License

[Apache License 2.0](LICENSE)
