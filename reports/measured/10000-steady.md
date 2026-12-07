# Migrato benchmark

Seeded 10,000 rows per trial at an offered 25 transactions/s.

| Mode | Snapshot (s) | End-to-end (s) | Writer fence (s) | Consistent |
| --- | ---: | ---: | ---: | --- |
| offline | 0.138 | 0.292 | 0.272 | True |
| live | 0.139 | 8.812 | 0.858 | True |
