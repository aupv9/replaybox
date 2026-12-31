2026-12-31T10:09:26+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 20591 fdatasync/s
4 workers with 0.5 CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### steady

|  | p50 ms | p95 ms | p99 ms | max ms | producer p95 +ms | PG CPUs | worker CPUs | worker MB | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|---|---|---|---|
| namastack-defaults | 1042.5 | 1959.1 | 2046.3 | 2600 | 0.52 | 0.01 | 0.04 | 217 | 0.02 | 2.4 | 0/1 |
| relaybox | 97.5 | 194.0 | 200.2 | 213 | 0.96 | 0.05 | 0.01 | 5 | 0.03 | 0.9 | 0/1 |

### Reconciliation, all rounds

| | committed | never delivered | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|
| namastack-defaults | 597 | 0 | 0 | 0 | 0 | 11.7 / 13.8 |
| relaybox | 594 | 0 | 0 | 0 | 0 | 11.4 / 13.3 |
