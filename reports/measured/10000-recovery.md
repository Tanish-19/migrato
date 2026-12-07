# Migrato benchmark

Seeded 10,000 rows per trial at an offered 25 transactions/s.

| Mode | Snapshot (s) | End-to-end (s) | Writer fence (s) | Consistent |
| --- | ---: | ---: | ---: | --- |
| offline | 0.148 | 0.433 | 0.301 | True |
| live | 0.150 | 12.779 | 0.717 | True |
