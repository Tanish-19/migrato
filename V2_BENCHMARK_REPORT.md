# Migrato V2 benchmark report

Measured on December 6, 2026 on an arm64 MacBook Air with 8 GiB RAM and Python 3.13.5. Trials used the same deterministic seed, workload mix, two-second warm-up and offered cap of 25 transactions/s unless specified. The full-verification arm uses the V1 cutover algorithm with the common updated replay loop. A separate reproduced V1 profile uses the original replay implementation.

| Seed rows | Mode | Trials | Final writer fence median (s) | Min | Max | SD | Snapshot median rows/s | Median to release (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Offline | 5 | 0.325 | 0.312 | 0.329 | 0.007 | 64,405 | 0.369 |
| 10,000 | Full cutover verification | 5 | 0.872 | 0.784 | 0.958 | 0.060 | 55,048 | 7.949 |
| 10,000 | Online + incremental | 5 | 0.792 | 0.709 | 1.360 | 0.296 | 58,969 | 9.778 |
| 100,000 | Offline | 5 | 1.572 | 1.558 | 2.019 | 0.177 | 181,539 | 1.702 |
| 100,000 | Full cutover verification | 5 | 1.780 | 1.737 | 3.102 | 0.522 | 186,223 | 10.525 |
| 100,000 | Online + incremental | 5 | 0.899 | 0.861 | 0.954 | 0.039 | 188,901 | 11.145 |
| 1,000,000 | Offline | 5 | 20.309 | 15.613 | 22.062 | 2.158 | 105,882 | 20.623 |
| 1,000,000 | Full cutover verification | 5 | 10.809 | 10.528 | 15.848 | 2.039 | 155,842 | 33.015 |
| 1,000,000 | Online + incremental | 5 | 0.993 | 0.874 | 1.008 | 0.061 | 200,469 | 30.622 |

## Verification and resources

| Seed rows | Mode | Snapshot lock held median (ms) | Final compare median (s) | Online scan median (s) | Online view fence median (s) | Final keys median | Max sampled Python process RSS (MiB) | Max write overlapping final fence (s) | Failed writes |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Full cutover verification | 3.486 | 0.200 | — | — | — | 81.4 | 0.962 | 0 |
| 10,000 | Offline | 5.662 | 0.117 | — | — | — | 71.5 | 0.329 | 0 |
| 10,000 | Online + incremental | 3.578 | 0.036 | 0.155 | 0.681 | 26 | 80.5 | 1.353 | 0 |
| 100,000 | Full cutover verification | 4.593 | 1.058 | — | — | — | 81.0 | 3.105 | 0 |
| 100,000 | Offline | 2.851 | 0.997 | — | — | — | 68.1 | 2.023 | 0 |
| 100,000 | Online + incremental | 4.395 | 0.032 | 1.175 | 0.718 | 128 | 81.8 | 0.959 | 0 |
| 1,000,000 | Full cutover verification | 4.438 | 10.182 | — | — | — | 74.5 | 15.856 | 0 |
| 1,000,000 | Offline | 11.869 | 10.307 | — | — | — | 58.8 | 22.063 | 0 |
| 1,000,000 | Online + incremental | 4.817 | 0.074 | 11.652 | 0.732 | 863 | 80.7 | 1.020 | 0 |

Writer interruption measures the held final fence through release. Actual workload latency includes advisory-lock waits, database work and commit. Raw files also include boundary-overlap latency, per-stage timings, independent audit duration and CPU time. Container resource samples cover MySQL, PostgreSQL, Kafka and Connect and exclude the Docker VM and unrelated host processes.

The highest sampled sum across the four core containers was 2,315.0 MiB. The largest sampled sum of Docker CPU percentages was 1,054.1%. Docker CPU percentages can sum above 100% on a multicore machine.

## Million-row cutover stages

| Stage | Full median (s) | Incremental median (s) |
| --- | ---: | ---: |
| Fence acquisition | 0.104 | 0.001 |
| Publish MySQL marker | 0.004 | 0.002 |
| Capture and drain combined | 0.656 | 0.758 |
| Marker first observed | 0.234 | 0.348 |
| Apply CDC in PostgreSQL | 0.084 | 0.083 |
| Acknowledge Kafka | 0.015 | 0.015 |
| Final verification | 10.182 | 0.077 |
| Synchronize sequences | 0.018 | 0.017 |
| Pin independent audit views | — | 0.002 |
| Activate route | 0.002 | 0.002 |
| Commit activation | 0.003 | 0.001 |
| Release writer fence | 0.002 | 0.002 |

Marker visibility includes any earlier CDC work needed to reach the marker in Kafka order. CDC application and acknowledgment timings overlap that capture-and-drain interval. Stage medians therefore do not add to the median total.

## Sustained offered load

| Offered transactions/s | Actual MySQL commits/s | Applied events/s | Kafka backlog start → end | Observed lag start → end (ms) |
| ---: | ---: | ---: | --- | --- |
| 25 | 23.2 | 90.0 | 158 → 48 | 172 → 101 |
| 100 | 87.5 | 342.6 | 557 → 174 | 433 → 338 |
| 250 | 124.2 | 469.1 | 439 → 751 | 473 → 361 |
| 500 | 99.0 | 386.8 | 769 → 216 | 484 → 574 |

Each load window lasted approximately 25 seconds and began after replay started and warmed up. Applied events are differences between durable PostgreSQL checkpoints. Backlog uses Kafka high watermarks and the durable next offset. The generator uses one integrated writer with the indicated rate cap. Lag samples describe the last applied source event. Initial windows that included worker startup are retained in raw files for reference.

The observed sustainability check allows up to one second of produced Kafka records in net backlog growth and requires replay to apply at least 95% of the expected row events. The workload generates about 3.75 row events and 5.75 framed Kafka records per committed transaction.

The highest observed sustainable workload by that check was 124.20 MySQL commits/s at an offered cap of 250/s. Replay applied 469.07 row events/s and Kafka backlog moved from 439 to 751 records during the window.

The highest actual write rate in the four warmed windows was 124.20 MySQL commits/s.

The worker SIGKILL trial advanced past the post-termination durable checkpoint in 4.522 seconds and passed the independent audit.

## Optional larger datasets

The full 5,000,000- and 10,000,000-row comparison matrices were deferred. The shared host volume reported about 5 GiB available at 98% usage after the primary matrix. A three-mode five-million-row set would add the same number of seeded rows as all fifteen million-row trials, before accounting for MySQL binlogs and PostgreSQL WAL.

Raw JSON and CSV are in [reports/v2](reports/v2). The [V1 profile](reports/v2/v1-profile.json) and its [stage timings](reports/v2/v1-profile-stages.json) accompany the unchanged original artifacts under reports/measured.
