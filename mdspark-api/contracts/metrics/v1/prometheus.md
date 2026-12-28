# Runtime metrics (C4), draft v1

Prometheus names and labels. Units are seconds and bytes, as Prometheus recommends; the run record
(C3) uses milliseconds and MiB. C3 is the source for reported results. These metrics are for
watching a run.

## Framework, port 9404 on every rank

Labels on every metric: `job_name` (from the job specification) and `rank`. Prometheus reserves
`job` for the scrape job.

| Name | Type | Extra labels | Meaning |
| --- | --- | --- | --- |
| `mdspark_iteration` | gauge | | Last finished iteration |
| `mdspark_phase_seconds_total` | counter | `phase`: `startup`, `load`, `compute`, `sync`, `barrier_wait` | Time spent per phase |
| `mdspark_objective` | gauge | | Objective in the last iteration |
| `mdspark_sync_bytes_total` | counter | | Bytes of model updates passed to the sync strategy |
| `mdspark_container_cpu_limit_cores` | gauge | | Enforced CPU limit; absent if there is none |
| `mdspark_container_memory_limit_bytes` | gauge | | Enforced memory limit; absent if there is none |
| `mdspark_container_cpu_seconds_total` | counter | | CPU time used by the container |
| `mdspark_container_memory_bytes` | gauge | | Memory used by the container |
| `mdspark_build_info` | gauge, always 1 | `version`, `commit` | Framework version |

## Predictor, port 8000

| Name | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `mdspark_predictor_requests_total` | counter | `endpoint`, `code` | Requests by HTTP status code |
| `mdspark_predictor_request_seconds` | histogram | `endpoint` | Response time |
| `mdspark_predictor_predictions_total` | counter | `algorithm`, `status` | Predictions by C1 status |
| `mdspark_predictor_model_info` | gauge, always 1 | `model_version` | Active model |

`algorithm` holds only trained workload names; anything else is counted as `other`. This keeps the
number of time series small.
