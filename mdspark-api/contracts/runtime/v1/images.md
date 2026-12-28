# Container interface (C5), draft v1

## Images

| Image | Runs |
| --- | --- |
| `ghcr.io/ravindu56/mdspark-coordinator` | MPI rank 0, and `mpirun` itself |
| `ghcr.io/ravindu56/mdspark-driver` | One Spark driver, started over SSH by `mpirun` |
| `ghcr.io/ravindu56/mdspark-predictor` | The prediction service (C1) |

The coordinator and driver images are two names for one build. `mpirun` needs the same Open MPI
version and the same paths on every rank.

- Tags are the framework version or the commit, never `latest` for a measured run. The label
  `org.opencontainers.image.revision` holds the commit.
- Ranks run as user `mdspark` (UID 1000), not as root. The NFS export must let that UID write.
- The framework is in `/opt/mdspark`. The entry point takes `driver`, or
  `coordinator` or `allocate` with the arguments of `mdspark-rank`.
- `allocate` runs alone, before the drivers exist, and needs only `/data/input` and the predictor.
  It prints one JSON object with `cpu`, `memory_mib` and `heap_mib` for each driver. The deployment
  creates the drivers with these values, and gives the same object to the run (`--allocation FILE`).

## Ports

| Port | Image | Use |
| --- | --- | --- |
| 2222 | coordinator, driver | SSH for `mpirun` |
| 9404 | coordinator, driver | Metrics (C4) |
| 8000 | predictor | API and metrics |

Open MPI opens further ports between ranks. All ranks need one network without a firewall between
them. The SSH port is reachable only inside that network and is never published on the host.

## Mounts

| Path | Access | Content |
| --- | --- | --- |
| `/data/input` | read | Datasets |
| `/data/shared` | write, the same volume on every rank | Partitions of running jobs |
| `/data/results` | write, coordinator and drivers | Run records and metrics |
| `/run/secrets/mdspark-ssh/id` | read | Private SSH key of the job, which also serves as host key. Never part of an image |

## Environment

`mpirun` passes on only the variables that it is told to (`-x NAME`). The launcher passes on every
variable in this table that is set.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SPARK_DRIVER_MEMORY` | 75% of RAM divided by the drivers | JVM heap of a driver, such as `480m` or `1g` |
| `MDSPARK_COORDINATOR_MEMORY` | `256m`, or `1g` with `--engine spark` | JVM heap of the coordinator |
| `SLOTS_OVERRIDE` | visible CPUs divided by the drivers | Spark cores per driver |
| `MPJ_SHARED_STORAGE` | `/data/shared` in the images | Folder that all ranks can read |
| `MDSPARK_GIT_COMMIT` | set in the image | Commit written to the run record |
| `MDSPARK_MPI_LIBRARY` | `libmpi.so.40` | MPI library to load |
| `MDSPARK_PREDICTOR_VERSION`, `MDSPARK_DEPLOY_VERSION` | not set | Versions written to the run record |

These variables belong to one container and are not passed on:

| Variable | Container | Meaning |
| --- | --- | --- |
| `MDSPARK_DRIVER_HOSTS` | coordinator | Comma-separated host names, one per driver. Required |
| `MDSPARK_START_TIMEOUT` | coordinator | Seconds to wait for all drivers (default 120) |
| `MDSPARK_NODE` | driver | Name of the physical host, for the run record |
| `MDSPARK_REQUESTED_CPU`, `MDSPARK_REQUESTED_MEMORY_MIB` | driver | The limits that were asked for, for the run record |

## Limits

- The deployment sets CPU and memory limits on every driver container. In containers,
  `SPARK_DRIVER_MEMORY` and `SLOTS_OVERRIDE` must be set, because the defaults look at the host.
- The memory limit covers the whole container: JVM heap, JVM overhead and MPI. The heap must
  therefore be smaller than the limit. `allocate` leaves 512 MiB; drivers used about 350 MiB.
- Swap must be off for drivers (`memswap_limit` equal to the memory limit). Otherwise a driver that
  exceeds its limit becomes slow instead of failing.
- Below 2 CPUs or about 1.8 GB, the JVM chooses the serial garbage collector instead of G1. Runs on
  both sides of that border are not comparable.
- Each rank reads its limits back from its cgroup and writes them to the run record (C3).

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | The job succeeded |
| 2 | Invalid arguments or job specification; nothing was started |
| 3 | `allocate` only: the drivers do not fit on their nodes |
| other | The job failed; all ranks were stopped |

These are the exit codes of the container. Do not use the exit code of a bare `mpirun`:
version 5.0.7 can return 0 after it has lost a driver. The entry point checks for this.
