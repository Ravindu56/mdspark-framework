# Cross-repository contracts

Every interface between the MDSpark repositories is defined here (spec §3). The predictor and
deploy repositories keep a pinned copy and test against it.

**Status: drafts of v1.** Development may use a draft after one team member has reviewed it. A draft
becomes v1 when both have. Until then it may change without a new version.
First review: done on 28 December 2026. Second review: open.

| Contract | File | Used by the framework today |
| --- | --- | --- |
| C1 Predictor API | `predictor/v1/openapi.yaml` | Yes, by `allocate`: `/v1/predict` only |
| C2 Job specification | `job/v1/job.schema.json` | No; the CLI takes options |
| C3 Run record | `metrics/v1/run-record.schema.json` | Yes, except `serialize_ms` |
| C4 Runtime metrics | `metrics/v1/prometheus.md` | No |
| C5 Container interface | `runtime/v1/images.md` | Yes, except the metrics port |

C6, the wire protocol for gRPC, is not written. It is needed only if the gRPC fallback replaces MPI.

## Rules

- After the review, a change that breaks a producer or a consumer gets a new folder (`v2`). Adding
  an optional field does not break anything.
- Readers of C1 answers and C3 records ignore fields they do not know. A job specification with an
  unknown field is refused.
- `examples/valid` and `examples/invalid` show what each schema accepts and refuses. The numbers in
  them are made up. `bin/check-contracts.py` checks them, and CI runs it.

## Points for the second review

These differ from the sketches in the base specification, or were left open there.

1. **C1 `status` instead of `out_of_range: true/false`.** A workload without training data, such as
   WordCount, needs a third answer: `unsupported`, without numbers.
2. **C1 asks for `cores_per_driver`, and optionally `driver_heap_mib`.** The prototype's predictor
   needs the cores, and its results do not carry over to other heap sizes.
3. **MiB everywhere.** The sketches say `memory_mb` and `memoryMb`, which can be read as 10^6 or
   2^20 bytes.
4. **C2 names a workload (`kmeans`) instead of a class.** A class name would let a job file load any
   class in the image, and would tie job files to package names.
5. **C2 has `format` (`csv` or `text`) and no `partitioning`.** The framework deals out lines in
   turn. It does not read Parquet or split by file.
6. **C2 accepts settings that the framework does not have yet:** checkpoints and `s3a://`. It must
   refuse them with a clear message until they exist.
7. **C3 `sync_ms` leaves out the barrier wait,** as the formula in spec §8 needs. The CSV files
   still include the wait in `sync_time_s`.
8. **C5 uses one build for the coordinator and driver images.**
9. **C3 lets a failed run leave out what it did not measure.** A job can fail before the dataset is
   read, so the dataset's size and checksum may be null and the list of drivers empty.
10. **C2 has `coresPerDriver`.** The predictor needs the Spark cores, and a predicted CPU limit can be
    a fraction such as 2.4.
11. **C1 `iterations` counts passes over the data,** so that FedAvg, with several local steps in each
    round, compares with the other modes.
12. **C3 has `cache_on_disk_mib` for each driver.** It shows runs that were slow for lack of memory.
13. **C5 has the command `allocate`.** Limits must be known before the containers exist (ADR 0006).
14. **C3 has `engine`.** It separates runs of the ordinary Spark baseline (ADR 0007).

To review: read the five files and these points, and write the result as a comment on the pull request
that turns the drafts into v1.
