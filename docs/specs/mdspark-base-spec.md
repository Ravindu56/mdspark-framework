# MDSpark Base Specification — Framework, Predictor, Deploy

Version 1.0 · 15 Nov 2026 · EC6070, Department of Computer Engineering, University of Jaffna

> Status: base specification, in implementation since 28 December 2026 (see §1, *Sequencing and prototype freeze*).

## 1. Purpose and scope

MDSpark is a JVM-native (Scala/Java) redesign of the multi-driver Spark prototype, split across three repositories, with the Python prototype frozen as the reference implementation. It keeps the architecture the prototype validated: a root coordinator, N independent Spark drivers, cross-driver model synchronization, and workload-aware CPU and memory allocation.

| Repository | Language | Owns |
| --- | --- | --- |
| [Ravindu56/mdspark-framework](https://github.com/Ravindu56/mdspark-framework) | Scala 2.13 (Java for the operator) | Coordinator, driver runtime, sync strategies, allocator, contracts, CLI, K8s operator |
| [Ravindu56/mdspark-predictor](https://github.com/Ravindu56/mdspark-predictor) | Python | Resource-demand model training and the prediction service |
| [Ravindu56/mdspark-deploy](https://github.com/Ravindu56/mdspark-deploy) | YAML, Helm, shell | Docker/Swarm stacks, Kubernetes manifests and Helm chart, experiment runner |
| [Multi-diver-spark-architecture-prototype](https://github.com/Ravindu56/Multi-diver-spark-architecture-prototype) | Python | Core code complete; tagged as the reference and baseline B0 before B0 is measured |

**Goals**

- G1: JVM-native multi-driver execution, with per-iteration cross-driver synchronization for iterative ML (K-Means, logistic regression) and batch analytics (WordCount).
- G2: Workload-aware per-driver CPU and memory allocation, driven by a Python prediction service.
- G3: A Docker/Swarm deployment as the evaluated EC6070 baseline, and a Kubernetes-native deployment as the extension track.
- G4: Reproducible experiments that compare the redesign with the prototype and with the proposal's two baselines.
- G5: Validation across separate physical hosts, which the prototype's single-laptop testbed could not show.

**Non-goals**

- Improving ML model accuracy or designing new ML algorithms.
- Stream processing.
- HPC/SLURM deployment.
- Multi-tenant SaaS concerns (billing, tenant isolation, a public API).

**Claim boundary carried over from the prototype.** Prior results were obtained on three VMs hosted on one laptop. Eight-worker runs were unstable, with the cause unmeasured. The redesign must not cite those results as multi-host evidence.

**Sequencing and prototype freeze.** The core code of the prototype is complete, so MDSpark development started on 28 December 2026. Remaining prototype work, such as the allocator and the evaluation runs, continues in parallel, and its findings are folded into this spec. The prototype must still be tagged at its final commit (proposed: `v1.0-prototype`) before any B0 measurement. That tag is cited for every prior result and used as baseline B0. Until then, parity tests name the prototype commit they were generated from.

## 2. System overview

A job flows from the experiment runner (deploy) to the coordinator (framework). The coordinator gets sizes from the predictor and starts N drivers, which synchronize every iteration. Run records then flow back to predictor training.

![MDSpark components by repository · contracts C1–C5](images/system-overview.png)

Each arrow that crosses a repo boundary is a versioned contract from §3. §4.2 gives the step-by-step lifecycle.

## 3. Cross-repo contracts and versioning

Every interface that crosses a repository boundary is written once, as a versioned file in `mdspark-framework/mdspark-api/contracts/`. The other repos pin a version of that file and test against it. The first drafts exist; their [README](../../mdspark-api/contracts/README.md) lists the points to review.

| Contract | Source of truth | Format | Producer | Consumers |
| --- | --- | --- | --- | --- |
| C1 Predictor API | `contracts/predictor/v1/openapi.yaml` | OpenAPI 3.1 | mdspark-predictor | mdspark-allocator (Scala client) |
| C2 Job specification | `contracts/job/v1/job.schema.json` | JSON Schema; also the K8s CRD | User / experiment runner | Coordinator, operator, deploy |
| C3 Experiment record | `contracts/metrics/v1/run-record.schema.json` | JSON Schema, JSON Lines files | Framework metrics | Predictor training, analysis |
| C4 Runtime metrics | `contracts/metrics/v1/prometheus.md` | Prometheus metric names and labels | Framework, predictor | Deploy (Grafana dashboards) |
| C5 Container interface | `contracts/runtime/v1/images.md` | Image names, env vars, ports, mounts | Framework, predictor | mdspark-deploy |
| C6 Sync wire protocol | `contracts/sync/v1/sync.proto` | Protobuf | Framework (internal) | Framework only |

**Versioning rules**

- Each repo uses SemVer and releases from Git tags (`vMAJOR.MINOR.PATCH`).
- Contracts are versioned by path (`v1`, `v2`), separately from the repo versions. A breaking change creates a new path; the old one stays supported for at least one framework minor release.
- A contract change goes in its own PR in mdspark-framework. The predictor and deploy repos then bump their pinned copy in a follow-up PR.
- `mdspark-deploy/COMPATIBILITY.md` lists every tested combination, for example framework 0.3.0 + predictor 0.2.1 + deploy 0.2.0. Experiment records store all three versions.

**Published artifacts**

| Artifact | Registry | Name |
| --- | --- | --- |
| Framework JARs | GitHub Packages (Maven) | `io.github.ravindu56:mdspark-*` |
| Framework image | GHCR | `ghcr.io/ravindu56/mdspark-driver`, `ghcr.io/ravindu56/mdspark-coordinator` |
| Operator image | GHCR | `ghcr.io/ravindu56/mdspark-operator` |
| Predictor image | GHCR | `ghcr.io/ravindu56/mdspark-predictor` |
| Helm chart | GHCR (OCI) | `oci://ghcr.io/ravindu56/charts/mdspark` |
| Model artifacts | GitHub Releases on mdspark-predictor (or MinIO) | `model-<family>-<yyyy.mm.n>.tar.gz` + model card |

## 4. mdspark-framework

One multi-module build with one version. It holds everything on the execution path, and nothing in it depends on Python.

```text
mdspark-framework/
├── mdspark-api/          contracts/, domain types, SPI traits (no Spark dependency)
├── mdspark-core/         coordinator, driver runtime, partitioning, checkpointing
├── mdspark-sync/         SyncStrategy implementations + Transport implementations
├── mdspark-allocator/    allocation policy, predictor client, fallback policy
├── mdspark-metrics/      timing breakdown, resource sampling, run-record writer, Prometheus
├── mdspark-cli/          single entry point: mdspark run | bench | validate | inspect
├── mdspark-examples/     WordCount, K-Means, LogisticRegression workloads
├── mdspark-operator/     Kubernetes operator for MultiDriverJob (extension track)
└── docs/adr/             architecture decision records
```

| Module | Responsibility | Depends on |
| --- | --- | --- |
| mdspark-api | Contracts, SPI traits | — |
| mdspark-core | Coordinator, driver lifecycle, data partitioning by metadata, checkpoint/restore | api, sync, metrics |
| mdspark-sync | Synchronous Allreduce, async parameter server, FedAvg; Open MPI, in-memory and gRPC transports | api |
| mdspark-allocator | Predictor client; turns predictions into per-driver CPU and memory; fallback to static sizing | — |
| mdspark-metrics | Per-iteration timing, CPU/memory sampling, JSON Lines run records, `/metrics` endpoint | api |
| mdspark-cli | Parses the job spec and launches the coordinator; replaces the prototype's many entry points (prototype #97) | core, allocator |
| mdspark-examples | Reference workloads implementing `IterativeWorkload` / `BatchWorkload` | api |
| mdspark-operator | Reconciles `MultiDriverJob` into gang-scheduled driver pods | api, allocator |

### 4.1 Core interfaces (SPI)

```scala
// mdspark-core (uses Spark)
trait IterativeWorkload {
  def load(spark: SparkContext, partition: Path): DriverData
  def nextState(state: Array[Double], globalUpdate: Array[Double],
                iteration: Int, maxIterations: Int): Array[Double]
  def objective(globalUpdate: Array[Double]): Double
  def partialStep(share: Double): Double       // parameter server (ADR 0005)
  // FedAvg (ADR 0004)
  def modelUpdate(model: Array[Double], first: Array[Double], last: Array[Double]): Array[Double]
  def averageModel(state: Array[Double], globalModelUpdate: Array[Double]): Array[Double]
  def stopRule: StopRule                       // StateChange or ObjectiveChange
}

trait DriverData {
  def statistics: Array[Double]                // summed over all drivers before training
  def prepare(globalStatistics: Array[Double]): Unit
  def initialState(seed: Long): Array[Double]
  def localUpdate(state: Array[Double]): Array[Double]
}

trait BatchWorkload {
  def localSums(spark: SparkContext, partition: Path): Array[(String, Long)]
}

// mdspark-api
trait SyncStrategy {
  def sync(update: Array[Double]): Array[Double]   // the sum over all drivers
}

trait Transport {
  def rank: Int; def size: Int
  def allreduceSum(values: Array[Double]): Array[Double]
  def broadcast(values: Array[Double], root: Int): Array[Double]
  def send(values: Array[Double], dest: Int): Unit
  def receive(length: Int, source: Int): Array[Double]
  def receiveAny(length: Int): (Int, Array[Double])
  def sendReceive(values: Array[Double], dest: Int, length: Int, source: Int): Array[Double]
  def barrier(): Unit
  def abort(code: Int): Unit
}

```

This lists the main methods; the code has the rest. State and updates are flat arrays, so every strategy and transport works for both K-Means centroids and logistic regression weights. [ADR 0002](../adr/0002-iterative-workload-interface.md) gives the reasons. A batch workload returns sums per key, which the coordinator adds; it uses no sync strategy.

### 4.2 Driver lifecycle

1. **Rendezvous.** The coordinator starts and the drivers register. Every driver gets a rank, the world size and its partition metadata.
2. **Allocation.** Before launch, `allocate` asks the predictor, applies the allocator and prints the limits of each driver. The deployment then creates the driver containers with these limits. All drivers get the same, because their partitions are equal in size ([ADR 0006](../adr/0006-allocation-before-launch.md)).
3. **Load.** Each driver creates its own SparkSession and reads its partition from shared storage. Load time is recorded separately from processing time.
4. **Iterate.** Each iteration runs `localUpdate`, then `sync`, then the coordinator's step and stop decision. Every phase is timed.
5. **Checkpoint.** Every k iterations, global state is written to shared storage, so a restarted driver resumes from the latest checkpoint.
6. **Finalize.** Root aggregation runs, the run record is written and the drivers stop.

### 4.3 Synchronization strategies

| Strategy | Behaviour | Key parameter | Default |
| --- | --- | --- | --- |
| Synchronous Allreduce | Every driver waits at a barrier each iteration; identical global state | reduce op (mean / sum); topology star (default), ring or tree | Yes (primary) |
| Async parameter server | Drivers push updates and pull the latest state without a barrier, unless they are more than s rounds ahead of the slowest ([ADR 0005](../adr/0005-parameter-server.md)) | staleness bound s (default 1) | No |
| FedAvg | Drivers run E local steps between averaging rounds ([ADR 0004](../adr/0004-fedavg-uses-the-global-step.md)) | local steps E (default 5); topology | No |
| None (baseline B2) | Drivers train alone until their own stop rule holds; models are averaged once at the end, weighted as in FedAvg | — | No |

In all four modes the drivers start from the same state and share the statistics for feature scaling, also in B2. Otherwise their models could not be averaged. The measured difference is therefore the synchronisation during training.

Transports: `MpiTransport` (our own wrapper over the Open MPI C library) is the default for deployments (D6), and `InMemoryTransport` runs N drivers in one JVM for tests. `mpirun` starts every rank: the coordinator is rank 0 and the drivers are ranks 1…N. The Allreduce topology is set per job: star (gather and broadcast through the coordinator; the default), ring (each rank exchanges parts of the array with its two neighbours) or tree (pairwise sums up to the coordinator, then a broadcast) (D8). The coordinator takes part in every topology with a zero update. After the Allreduce it broadcasts the next state, so the measured sync time includes one broadcast that does not depend on the topology. Open MPI's native `allReduce` is kept as a measured comparison. A gRPC transport behind the same trait is the last-resort fallback.

### 4.4 Metrics emitted

- Per iteration: `compute_ms`, `sync_ms`, `barrier_wait_ms`, `serialize_ms`, `state_bytes`.
- Per run: `startup_ms`, `load_ms`, `total_ms`, iterations to converge, final objective (WCSS or loss).
- Sampled every second per driver: CPU cores used, RSS and JVM heap, against the allocated limits.
- The split between useful iteration time and startup overhead is part of the schema, not left to analysis scripts.

### 4.5 Job specification (example)

```yaml
apiVersion: mdspark.io/v1
kind: MultiDriverJob
metadata: { name: kmeans-1g-4d }
spec:
  workload: { name: kmeans, params: { k: 8, maxIter: 30, tol: 1.0e-4, seed: 42 } }
  data: { uri: "file:///data/input/kmeans-1g.csv", format: csv }
  drivers: 4
  sync: { strategy: allreduce, topology: star, checkpointEvery: 5 }
  allocation: { mode: predicted, fallback: { cpu: 2, memoryMib: 2048 } }
  experiment: { id: E2-kmeans-scaling, repeat: 3, pilot: true }
```

The schema is the draft of [C2](../../mdspark-api/contracts/job/v1/job.schema.json).

### 4.6 Tests

- Unit: strategies and allocator against fixed inputs.
- Integration: N drivers in one JVM over `InMemoryTransport`, with Spark in local mode.
- Parity: the same dataset and seed as the prototype must give matching centroids or weights within tolerance (proposed: relative error below 1e-6 for synchronous Allreduce).
- Container: Testcontainers runs a coordinator and 2 drivers over Open MPI.

### 4.7 Platform baseline

| Component | Version | Note |
| --- | --- | --- |
| Scala | 2.13 | [Spark 4.2.0 is published for Scala 2.13](https://index.scala-lang.org/apache/spark/artifacts/spark-pipelines/4.2.0) |
| Apache Spark | 4.2.0 | [Released July 2026](https://spark.apache.org/releases/spark-release-4-2-0.html), the third 4.x release |
| JDK | 25 | The MPI wrapper needs JDK 22 or later; 25 is the long-term-support release that Spark 4.2 supports |
| Build | sbt | One multi-project build |
| MPI library | Open MPI 5.0.x | Called through our own wrapper ([ADR 0001](../adr/0001-own-mpi-wrapper.md)); a packaged build is enough |
| Operator | Java | Java Operator SDK or fabric8 client |
| Licence | Apache-2.0 | Open MPI's BSD-style licence is compatible |

**Open MPI integration spike (before M1).** Passed on 28 Dec 2026, on one host with 5 containers (ADR 0001). The check:

- Base image: Open MPI 5.0.x, JDK 25 and Spark 4.2.0.
- 4 containers started by `mpirun` from a hostfile. Each rank opens a SparkSession and runs an Allreduce of 1,000,000 doubles via star, ring and the native `allReduce`, checked against the exact sum. `docker/test-cluster.sh` runs this in CI, with the Allreduce and the Spark jobs as separate steps.
- Pass: correct results. Fail: adopt the gRPC fallback and record the reason in an ADR.

**Launching.** `mpirun` starts every rank over SSH, so the images run `sshd`, share a key and run ranks as a non-root user. On Swarm, a launcher service builds the hostfile from Swarm DNS names. On Kubernetes, the operator creates a Volcano Job with the `mpi` plugin, which sets up SSH and per-task host files. The Kubeflow MPI Operator would also work, because it uses standard `mpirun`.

## 5. mdspark-predictor

A Python service that returns per-driver CPU and memory demand as an interval: a median plus an upper bound. It is called once per driver at job launch, never per iteration, so it stays off the execution path.

```text
mdspark-predictor/
├── contract/        pinned copy of predictor/v1/openapi.yaml + run-record schema
├── training/
│   ├── ingest.py    reads C3 run records (JSON Lines) into a feature table
│   ├── features.py  WorkloadProfile → feature vector
│   ├── models/      quantile regression / GBM (primary), optional LSTM comparison
│   └── evaluate.py  MAE, interval coverage, out-of-range behaviour
├── service/         FastAPI app, model loader, /metrics
├── models/          model cards only (weights live in Releases / MinIO)
├── tests/           contract tests, coverage regression tests
└── Dockerfile
```

### 5.1 Service API (C1, v1)

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/v1/predict` | Predict demand for one driver's workload profile |
| POST | `/v1/predict/batch` | Predict for all drivers of one job in one call |
| GET | `/v1/models/active` | Active model version and its model card |
| GET | `/healthz`, `/readyz` | Liveness; readiness (model loaded) |
| GET | `/metrics` | Prometheus metrics |

Request and response:

```json
// POST /v1/predict
{ "algorithm": "kmeans", "dataset_bytes": 1073741824, "rows": 12000000,
  "features": 20, "iterations": 30, "k": 8, "drivers": 4,
  "cores_per_driver": 2, "sync_strategy": "allreduce" }

// 200 OK
{ "model_version": "gbm-q-2026.12.1", "status": "ok", "reasons": [],
  "cpu_cores": { "p50": 1.6, "upper": 2.4, "quantile": 0.90 },
  "memory_mib": { "p50": 1800, "upper": 2600, "quantile": 0.90 } }
```

`status` is `ok`, `out_of_range` or `unsupported`. The [C1 draft](../../mdspark-api/contracts/predictor/v1/openapi.yaml) defines them.

### 5.2 Model requirements

- Each prediction gives a median and an upper quantile (p90, D13) for CPU p95 and peak memory.
- `status` is `out_of_range` when any input lies outside the training feature ranges recorded in the model card. The allocator must not trust an extrapolated value silently.
- Acceptance gate for a new active model: upper-bound coverage of at least 90% on held-out runs, for each algorithm, for both CPU and memory. The prototype predictor reached 75% for K-Means CPU p95.
- Models are trained only on runs in which Docker or Kubernetes limits were actually enforced. The prototype's data collection did not enforce memory caps.

### 5.3 Model card (stored with every model)

Version, model family, training-data hash and run count, feature ranges, per-algorithm MAE and coverage, the framework version the data came from, and the training date.

### 5.4 Non-functional targets

- p99 latency below 100 ms for a batch of 8 drivers on lab hardware.
- Stateless and horizontally scalable; the model is loaded at start.
- Failure is never fatal to a job: the framework applies a 2 s timeout and falls back to static allocation (§4).

Stack: Python 3.11+, FastAPI and Pydantic, scikit-learn (and LightGBM for quantile GBM), PyTorch only if the optional LSTM comparison is built, pytest, ruff and mypy.

## 6. mdspark-deploy

This repo turns published images and charts into running clusters, and it runs the experiments. It has two targets: Docker/Swarm, the evaluated EC6070 baseline, and Kubernetes, the extension track. It contains no framework source code.

```text
mdspark-deploy/
├── docker/
│   ├── compose/         single-host dev stack (coordinator, N drivers, predictor, NFS, Prometheus)
│   └── swarm/           multi-node stack files, node labels, NFS volume definition
├── k8s/
│   ├── cluster/         k3s install notes for 2–3 lab servers
│   ├── crds/            MultiDriverJob CRD (generated from C2)
│   └── charts/mdspark/  Helm chart: operator, predictor, RBAC, storage, dashboards
├── observability/       Prometheus scrape config, Grafana dashboards (C4)
├── experiments/
│   ├── matrices/        experiment grids as YAML (E1…En)
│   ├── run.sh           expands a matrix into job specs and submits them
│   └── results/         run records (git-ignored; archived per release)
├── datasets/            generators and checksums for synthetic datasets
└── COMPATIBILITY.md     tested framework × predictor × deploy versions
```

### 6.1 Target comparison

| Concern | Docker / Swarm (baseline) | Kubernetes (extension) |
| --- | --- | --- |
| Job submission | `mdspark run job.yaml` against the stack | `kubectl apply` of a `MultiDriverJob`, reconciled by the operator |
| Coordinator | Its own service | Operator controller plus a coordinator pod per job |
| Drivers | One service replica per rank, placed by node labels | One pod per driver; Spark executors as pods (client mode) |
| Discovery | Swarm DNS; launcher writes the `mpirun` hostfile | Volcano svc plugin: headless Service and per-task host files |
| Gang start | The coordinator waits for N registrations, with a timeout | Gang scheduler (PodGroup with minMember = N) |
| Shared storage | NFS volume (default), or MinIO via `s3a://` | ReadWriteMany PVC via an NFS provisioner, or MinIO via `s3a://` |
| Resource enforcement | `deploy.resources.limits` per replica | Pod `requests` and `limits` set by the allocator |
| Predictor | Service | Deployment + Service, readiness probe |
| Metrics | Prometheus + Grafana containers | kube-prometheus-stack |

### 6.2 Requirements for valid experiments

- At least two physical hosts for every scaling result. Co-located VMs are reported only as development runs.
- Limits are enforced and verified: each run record stores the limits read back from the container runtime, not just the requested values.
- Clock sync (chrony) on all hosts, so cross-host timing is comparable.
- Every dataset has a fixed generator seed and a recorded checksum.
- A run is valid only when its record carries the framework, predictor and deploy versions.

### 6.3 CI for this repo

hadolint for any Dockerfiles, `docker compose config` validation, `helm lint` and `helm template` piped into kubeconform, and a smoke job that starts the compose stack and runs a 2-driver WordCount.

## 7. Engineering conventions

The same rules apply in all three repos, so either team member can work in any of them.

- **Branching:** `main` is protected and always releasable. Use short-lived `feat/`, `fix/` and `exp/` branches, and merge them with a merge commit: mdspark-deploy pins commits, and squashing would remove them from `main`.
- **Reviews:** every PR is approved by the other team member. A contract change also needs a linked follow-up issue in each consuming repo.
- **Commits:** Conventional Commits (`feat(sync): add FedAvg strategy`), so changelogs can be generated per release.
- **Planning:** one GitHub Project board spanning all three repos, using labels `area/*`, `phase/*` and `objective/1a–2d`.
- **Decisions:** ADRs in `mdspark-framework/docs/adr/NNNN-title.md`. Each row of §10 becomes one ADR.
- **CI (GitHub Actions):**
  - framework: compile, scalafmt check, unit and integration tests, publish JARs and images on tag;
  - predictor: ruff, mypy, pytest, contract test against the pinned OpenAPI file, image on tag;
  - deploy: §6.3.
- **Docs in each repo:** README (quick start in under 10 commands), `ARCHITECTURE.md`, `CONTRIBUTING.md` and `CHANGELOG.md`.

## 8. Evaluation mapping

The redesign is evaluated in these configurations on the proposal's metrics, and every experiment maps to one secondary objective.

| Configuration | Drivers | Sync | Allocation | Purpose |
| --- | --- | --- | --- | --- |
| B0 Prototype (PySpark, frozen tag) | N | Allreduce | Static | Parity: isolates the effect of the language and Spark-version change |
| B1 Single-driver Spark | 1 | — | Static | Proposal baseline (i) |
| B2 Multi-driver, no sync, no prediction | N | None (independent) | Static | Proposal baseline (ii) |
| B3 Ordinary Spark cluster | 1, with N executors | — | Static | Added on 29 December 2026: shows what several drivers gain over one driver with the same resources (ADR 0007) |
| F Full MDSpark | N | Allreduce / PS / FedAvg | Predicted | Framework under test |

| Metric | Definition | Source field (C3) |
| --- | --- | --- |
| Execution time | Coordinator start to final aggregation | `total_ms` |
| Load vs processing time | Data load time vs iteration time | `load_ms`, sum of `compute_ms` + `sync_ms` |
| Synchronization overhead | Share of iteration time spent in sync and waiting | (`sync_ms` + `barrier_wait_ms`) / iteration time |
| Convergence rate | Iterations, and time, to reach tolerance | `iterations`, objective per iteration |
| CPU utilization | Mean and p95 cores used / cores allocated | sampled series |
| Memory utilization | Peak RSS / memory limit | sampled series |
| Throughput | Input bytes / processing time | `input_bytes`, timings |
| Allocation quality | Over-allocation, and under-allocation events (throttling, OOM) | limits vs usage |

| Objective | Repo(s) | Evidence |
| --- | --- | --- |
| 1a Cloud adaptation | deploy | Swarm runs on at least 2 physical hosts with NFS |
| 1b Cross-driver sync | framework (sync) | Parity tests and the sync-overhead metric |
| 1c Workload coverage | framework (examples) | WordCount, K-Means and LogReg on B0–F |
| 2a Profiling dataset | framework (metrics) + deploy | Run records with enforced limits |
| 2b Prediction model | predictor | Coverage of at least 90%, MAE, out-of-range behaviour |
| 2c Allocation strategy | framework (allocator) | F vs B2 on utilization and time |
| 2d Comparative evaluation | deploy (experiments) | Full grid, B0–F |

Proposed experiment grid: drivers {1, 2, 4, 8} × data size {100 MB, 1 GB, 5 GB} × workload {WordCount, K-Means, LogReg} × sync {Allreduce, PS, FedAvg} for the ML workloads, 3 repetitions each, reporting the median and range. Eight drivers stay in the grid only once the instability seen in the prototype is explained.

## 9. Milestones

There are seven milestones, M0–M6. M0–M5 make up the EC6070 deliverable, and M6 is the Kubernetes extension. Each one ends at a gate that must pass before the next starts. Development started once the prototype's core code was complete. No dates are set yet.

1. **M0 Bootstrap** (all repos): builds, CI, module skeletons (`mdspark-operator` starts with M6), contracts C1–C5 at draft v1, ADRs for D1–D16, Open MPI spike (§4.7).
   - Gate: CI green in all three repos; contracts reviewed by both members; the Open MPI spike passes, or the gRPC fallback is adopted.
2. **M1 Core on one host** (framework): coordinator, driver lifecycle, synchronous Allreduce over `InMemoryTransport` and `MpiTransport`, and the three example workloads.
   - Gate: parity with B0 on K-Means and LogReg (same seed, within tolerance).
3. **M2 Containerized** (framework + deploy): driver, coordinator and predictor-stub images; compose stack with NFS; run records written to C3.
   - Gate: 4-driver K-Means and LogReg pass on the compose stack; the record validates against its schema.
4. **M3 Multi-host Swarm** (deploy): 2–3 physical hosts, enforced limits, the scaling grid for B1, B2, B3 and F (static allocation), and PS and FedAvg added.
   - Gate: a cross-host scaling result exists; the 8-driver behaviour is explained or 8 drivers are dropped with a stated reason.
5. **M4 Prediction + allocation** (predictor + framework): retrain on the M3 records, the predictor service, the allocator with fallback.
   - Gate: upper-bound coverage of at least 90% per algorithm; F with predicted allocation runs end to end.
6. **M5 Full evaluation** (deploy): the complete grid B0–F, analysis, thesis figures.
   - Gate: every metric in §8 is reported with its run-record provenance.
7. **M6 Kubernetes extension** (framework operator + deploy chart): MultiDriverJob CRD, operator, gang scheduling and the Helm chart on k3s.
   - Gate: the same K-Means job runs on Swarm and on k3s with matching results.

## 10. Decisions

All 16 decisions were settled on 15 Nov 2026; ADR 0001 records D6 and ADR 0003 the others. Three follow-up items came out of them:

- [x] Open MPI integration spike: JDK 25, Spark 4.2.0 and `mpirun` across containers (§4.7). Passed on one host; several hosts follow in M3.
- [x] Choose the JDK for all images: 25 (ADR 0001).
- [x] Set the B0 parity tolerance after the first parity run: 1e-6 relative stays. Measured differences are below 1e-14.

| # | Decision | Chosen | Effect on this spec |
| --- | --- | --- | --- |
| D1 | Framework repo name | Renamed to `mdspark-framework` | Links updated in §1 |
| D2 | Scope | Docker/Swarm is evaluated; Kubernetes is the extension | M6 sits outside the EC6070 deliverable |
| D3 | Language | Scala 2.13 for core and sync; Java for the operator | §4.7 |
| D4 | Spark version | 4.2.0 | B0 comparison covers both the language and the Spark version (§8) |
| D5 | Build tool | sbt | §4.7 |
| D6 | Cross-driver transport | Own wrapper over the Open MPI C library (revised from the Java bindings on 28 Dec, ADR 0001) | `MpiTransport` is the default; Open MPI spike before M1; gRPC as last-resort fallback |
| D7 | Coordinator placement | Separate process | Coordinator is MPI rank 0, started by the same `mpirun` |
| D8 | Allreduce topology | Configurable: star (default), ring, tree | `sync.topology` in the job spec |
| D9 | Parameter-server host | Coordinator | No extra PS process |
| D10 | Shared storage | Both NFS and MinIO | Data URIs `file://` and `s3a://` (§6.1) |
| D11 | Experiments location | `mdspark-deploy/experiments` | §6 |
| D12 | Primary predictor model | Quantile GBM / regression | An LSTM is optional, as a comparison only |
| D13 | Upper-bound quantile | p90 | Matches the 90% coverage gate |
| D14 | Allocator policy | Upper bound + 10% headroom; static fallback when the status is `out_of_range` or `unsupported` | mdspark-allocator |
| D15 | Gang scheduler | Volcano (PodGroup minMember); Volcano Job also launches `mpirun` | M6 |
| D16 | Licence | Apache-2.0 | LICENSE file in all three repos |

## References

- Saleh et al., "MPJ-SPARK Integration-Based Technique to Enhance Big Data Analytics in High Performance Computing Environments," *IEEE Access*, 2025, doi: 10.1109/ACCESS.2025.3584744. (State-of-the-art architectural reference.)
- [Apache Spark 4.2.0 release notes](https://spark.apache.org/releases/spark-release-4-2-0.html)
- [Volcano MPI plugin](https://volcano.sh/en/docs/user-guide/how_to_use_mpi_plugin)
