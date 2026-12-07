# Benchmark report

Measured on November 29, 2026 on an arm64 MacBook Air with 8 GiB RAM and Python 3.12.13. The stack used Docker Desktop with MySQL 8.4, PostgreSQL 17, Kafka 4.0 and Debezium 3.3.1.

Each pair used the same deterministic seed, write mix, offered load of 25 transactions/s, two-second warm-up, batch size of 2,000 and two snapshot readers. Workload transactions continued until each route switched. All reported trials verified the final source and target data and observed a subsequent PostgreSQL workload commit.

| Seed rows | Trial | Mode | Copied rows | Snapshot (s) | Rows/s | End-to-end (s) | Writer fence (s) |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Steady | Offline | 10,075 | 0.138 | 73,140 | 0.292 | 0.272 |
| 10,000 | Steady | Live | 10,198 | 0.139 | 73,588 | 8.812 | 0.858 |
| 10,000 | Worker restart | Offline | 10,081 | 0.148 | 68,215 | 0.433 | 0.301 |
| 10,000 | Worker restart | Live | 10,201 | 0.150 | 67,851 | 12.779 | 0.717 |
| 100,000 | Steady | Offline | 100,081 | 0.515 | 194,353 | 1.631 | 1.493 |
| 100,000 | Steady | Live | 100,207 | 0.543 | 184,389 | 10.151 | 2.042 |
| 1,000,000 | Steady | Offline | 1,000,069 | 4.028 | 248,258 | 13.404 | 13.362 |
| 1,000,000 | Steady | Live | 1,000,162 | 4.353 | 229,790 | 22.894 | 11.125 |

| Seed rows | Trial | Mode | CDC events | CDC drain events/s | Peak sampled lag (ms) | Peak Python RSS (MiB) | Python CPU (s) | Worker recovery (s) |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | Steady | Offline | 0 | — | — | 60.4 | 0.373 | — |
| 10,000 | Steady | Live | 372 | 163.2 | 616 | 68.1 | 1.546 | — |
| 10,000 | Worker restart | Offline | 0 | — | — | 58.3 | 0.364 | — |
| 10,000 | Worker restart | Live | 735 | 214.7 | 557 | 70.4 | 2.003 | 4.021 |
| 100,000 | Steady | Offline | 0 | — | — | 57.9 | 1.527 | — |
| 100,000 | Steady | Live | 382 | 74.1 | 805 | 65.9 | 2.689 | — |
| 1,000,000 | Steady | Offline | 0 | — | — | 57.0 | 12.590 | — |
| 1,000,000 | Steady | Live | 743 | 117.8 | 959 | 64.7 | 14.654 | — |

## Interpretation

The live writer fence was longer at 10,000 and 100,000 rows. At 1,000,000 rows, live migration reduced the measured fence from 13.362 s to 11.125 s, about 17%. Full data verification accounts for much of the remaining interruption at that size.

The offline writer fence includes schema creation, snapshot, verification and route activation. The live writer fence includes the marker drain, final full verification and activation. End-to-end timing starts after seeding and warm-up. Source writes before each snapshot explain the difference between seeded and copied rows.

CDC draining throughput is the rate reported by final marker replay. Lag and RSS are sampled, and resource values cover the measured Python processes. Worker recovery measures the time from SIGKILL until reported CDC application advances past the durable post-termination count. The results are single-run observations for this machine and workload.

## Raw results

- 10,000 rows, steady [JSON](reports/measured/10000-steady.json) · [CSV](reports/measured/10000-steady.csv) · [Summary](reports/measured/10000-steady.md)
- 10,000 rows, worker restart [JSON](reports/measured/10000-recovery.json) · [CSV](reports/measured/10000-recovery.csv) · [Summary](reports/measured/10000-recovery.md)
- 100,000 rows, steady [JSON](reports/measured/100000-steady.json) · [CSV](reports/measured/100000-steady.csv) · [Summary](reports/measured/100000-steady.md)
- 1,000,000 rows, steady [JSON](reports/measured/1000000-steady.json) · [CSV](reports/measured/1000000-steady.csv) · [Summary](reports/measured/1000000-steady.md)

See the [operating guide](docs/OPERATIONS.md) for the reproduction method and cutover assumptions.
