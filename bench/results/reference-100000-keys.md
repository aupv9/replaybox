2026-12-31T09:18:13+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 19170 fdatasync/s
4 workers with 0.5 CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### max

|  | events/s | PG CPUs | worker CPUs | load CPUs | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|
| relaybox-32 | 5328 (4824..5338) | 1.91 (1.87..1.94) | 0.79 (0.79..0.79) | 0.57 (0.55..0.57) | 0.13 (0.11..0.13) | 4.8 (2.3..6.8) | 0/3 |
| namastack | 7311 (6338..7473) | 0.54 (0.52..0.56) | 1.98 (1.96..2.00) | 0.50 (0.49..0.55) | 0.05 (0.03..0.10) | 8.6 (4.3..9.0) | 0/3 |

### Reconciliation, all rounds

| | committed | never delivered | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|
| relaybox-32 | 422996 | 0 | 0 | 0 | 0 | 11.7 / 22.4 |
| namastack | 399889 | 0 | 0 | 0 | 0 | 13.2 / 41.3 |
