# V1 versus V2

The original one-million-row V1 trial measured 11.125 seconds of write interruption and 229,790 snapshot rows/s. Reproducing that workflow with stage timing measured an 11.675-second fence. The full comparison accounted for 10.228 seconds.

| One-million-row mode | Trials | Median final fence (s) | Median full or incremental comparison (s) | Median snapshot rows/s |
| --- | ---: | ---: | ---: | ---: |
| Original V1 workflow, reproduced | 1 | 11.675 | 10.228 | 225,419 |
| Offline | 5 | 20.309 | 10.307 | 105,882 |
| V1 cutover algorithm with updated replay | 5 | 10.809 | 10.182 | 155,842 |
| V2 online plus incremental | 5 | 0.993 | 0.074 | 200,469 |

V2 reduced the median final fence by 90.8% against the repeated full-verification control. 4 of 5 optimized trials finished the final fence in under one second. The longest application write call overlapping an optimized final fence took 1.020 seconds.

The online verification boundary added a separate median 0.732-second fence. It allowed writers to continue for the subsequent median 11.652-second full scan. The final verification checked a median 863 changed keys. The independent audit ran after the final fence was released.

The repeated full and incremental arms use the same updated CDC implementation, workload and hardware. The reproduced original V1 run is kept separately so the two comparisons are distinguishable. New replay frames use one transaction existence lookup, and Kafka acknowledgments cover batches of PostgreSQL commits. PostgreSQL still persists the data, transaction fingerprints and next offset together.

[V2 benchmark report and raw results](V2_BENCHMARK_REPORT.md) · [Original V1 benchmarks](BENCHMARK_REPORT.md)
