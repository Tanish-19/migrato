# V2 implementation plan

The baseline audit is complete. Implementation and measurement evidence is recorded in the V2 test and benchmark reports.

The existing local suite passes 13 unit tests and skips 10 service tests without --services. Docker was stopped at the start of this audit. Original measured artifacts remain under reports/measured.

1. Reproduce the service suite and baseline, adding separate acquisition, barrier publication, drain, comparison, sequence, activation, commit and release timings.
2. Establish paired repeatable-read views under a brief integrated writer fence after marker replay. Release writers before scanning. Record a verification generation and boundary durably.
3. Track both old and new primary keys in the same target transaction as CDC changes. Bind verification state to source UUID, topic identity, schema plan and generation. Invalidate interrupted scans.
4. Final cutover must drain another marker and compare the complete dirty-key set. Retain full comparison fallback. Independently validate frozen cutover read views after releasing writers.
5. Optimize replay database round trips only with regression coverage for event identity, ordering and recovery.
6. Measure five trials for primary configurations and sustained offered loads of 25, 100, 250 and 500 transactions/s. Record actual commits, latency, failures and infrastructure resources.
7. Complete adversarial tests, observability validation and V2 reports.

An online scan cannot certify arbitrary target changes after its read view. The final design must either capture target mutations too or enforce exclusive target writes and explicitly invalidate verification when that contract fails. Dirty-key tracking and verification-state integrity require real-service adversarial tests before enabling incremental cutover.

The baseline real-service suite completed with 23 passes in 138.47 seconds. The reproduced one-million-row live fence lasted 11.675 seconds, of which 10.228 seconds was full comparison. The initial MySQL global read lock took 2.75 ms to acquire and stayed held through release for 3.03 ms. See the raw V1 profile in reports/v2.
