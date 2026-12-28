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
- The framework is in `/opt/mdspark`. The entry point of a rank is `/opt/mdspark/bin/mdspark-rank`.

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
| `/run/secrets/mdspark-ssh` | read | SSH key pair of the job. Never part of an image |

## Environment

`mpirun` passes on only the variables that it is told to (`-x NAME`). The launcher passes on every
variable in this table that is set.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SPARK_DRIVER_MEMORY` | 75% of RAM divided by the drivers | JVM heap of a driver, such as `480m` or `1g` |
| `MDSPARK_COORDINATOR_MEMORY` | `256m` | JVM heap of the coordinator |
| `SLOTS_OVERRIDE` | visible CPUs divided by the drivers | Spark cores per driver |
| `MPJ_SHARED_STORAGE` | `/data/shared` in the images | Folder that all ranks can read |
| `MDSPARK_GIT_COMMIT` | set in the image | Commit written to the run record |
| `MDSPARK_MPI_LIBRARY` | `libmpi.so.40` | MPI library to load |

## Limits

- The deployment sets CPU and memory limits on every driver container. In containers,
  `SPARK_DRIVER_MEMORY` and `SLOTS_OVERRIDE` must be set, because the defaults look at the host.
- The memory limit covers the whole container: JVM heap, JVM overhead and MPI. The heap must
  therefore be smaller than the limit. The share is set after the first measurements in containers.
- Each rank reads its limits back from its cgroup and writes them to the run record (C3).

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | The job succeeded |
| 2 | Invalid arguments or job specification; nothing was started |
| other | The job failed; all ranks were stopped |
