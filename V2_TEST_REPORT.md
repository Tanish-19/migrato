# Migrato V2 test report

The existing real-service recovery run completed with 23 passes in 138.47 seconds. The release suite passed all 30 tests, with zero failures or skips, in 212.41 seconds on December 6, 2026. It ran on the 8 GiB arm64 MacBook Air with Python 3.13.5 and the real four-service Docker Compose stack.

| Evidence | Result |
| --- | --- |
| Concurrent writes, updates, deletes, inserts and primary-key changes after the first view boundary | Online and final comparisons passed |
| Independent audit after target writes resumed | Frozen source and target data still matched after a real target update |
| Missing and extra target rows | Online comparison reported both and cutover kept the MySQL route |
| Deleted journal entries and failed activation | Activation rolled back and the next attempt completed a full comparison |
| Online verifier SIGKILL | Incomplete generation remained durable and full fallback passed |
| Terminated PostgreSQL session during final incremental comparison | First attempt aborted and the next incremental attempt passed |
| Replay worker SIGKILL with both online views open | Online proof survived and resumed replay applied both checked keys |
| PostgreSQL, Kafka and Debezium interruption | Recovery preserved the verified generation and cutover passed incrementally |
| Replayed transaction and incomplete Kafka frame | Replay did not add duplicate changed keys or activate after incomplete framing |
| Standalone V2 CLI | Online verification, 12-key incremental cutover, independent audit and writes on both routes passed |
| Packaging | Built the wheel and confirmed it includes the incremental verifier |
| Observability profile | Prometheus scraped the exporter and Grafana proxied the real healthy scrape |

A long pause in the earlier 29-test run came from MySQL exhausting connections while disposable connectors from earlier benchmark and test runs remained active. Stopping 13 completed connectors allowed the same run to finish. The fixtures now stop their own connectors at teardown. Benchmark trials stop their own connectors as well. An occupied Grafana port was resolved with the Compose port override.

```sh
python -m pytest -xq --services --faults --tb=short
```
