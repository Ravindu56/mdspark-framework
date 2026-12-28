# ADR 0003: The decisions of 15 November 2026

- Status: accepted
- Date: decided on 15 November 2026, written down on 28 December 2026
- Covers: D1 to D16 of the base specification, except D6, which ADR 0001 replaced.

The specification (§10) lists what was decided. This record adds why, and what would make us look at
a decision again. The reasons were written down afterwards, from the specification.

| # | Decision | Why | Look again if |
| --- | --- | --- | --- |
| D1 | The repository is `mdspark-framework` | It holds the framework only; predictor and deployment have their own repositories | |
| D2 | Docker and Swarm are evaluated, Kubernetes is an extension | The evaluation must fit the lab's machines and the course | Several servers are available before M5 |
| D3 | Scala 2.13 for core and sync, Java for the operator | Spark's own language and its build for 2.13; the operator SDKs are Java libraries | |
| D4 | Spark 4.2.0 | The latest release when decided. Comparisons with the prototype then cover the language and the Spark version together | A bug fix release is needed |
| D5 | sbt | One build for all Scala modules, which Spark's cross-version artifacts expect | |
| D7 | The coordinator is a separate process, MPI rank 0 | It holds no data, so its memory does not mix with a driver's measurements | |
| D8 | Allreduce topology is a setting: star, ring or tree | Which one is fastest depends on the number of drivers, the array size and the network | Measurements on several hosts show that one always wins |
| D9 | The parameter server runs in the coordinator | No additional process to place and size | The coordinator becomes the bottleneck |
| D10 | NFS and MinIO | NFS needs no change in jobs; `s3a://` fits Kubernetes | |
| D11 | Experiments live in `mdspark-deploy/experiments` | They need the stacks and the versions of all images, which are recorded there | |
| D12 | The predictor is a quantile model of boosted trees or a regression | It gives an upper bound directly and needs few runs to train. An LSTM is a comparison only | Coverage stays below the gate of M4 |
| D13 | The upper bound is the 90% quantile | It matches the coverage gate of 90% | |
| D14 | Allocate the upper bound plus 10%. Use static sizes when the predictor has no answer inside its training range | Too little memory ends a job, too much only costs capacity. The prototype's predictor was too low outside its range | Measured waste is too high |
| D15 | Volcano as gang scheduler | All ranks must start together. Its MPI plugin also prepares SSH and host files | The Kubeflow MPI Operator turns out simpler in M6 |
| D16 | Apache-2.0 in all repositories | Same licence as Spark, and compatible with Open MPI's | |
