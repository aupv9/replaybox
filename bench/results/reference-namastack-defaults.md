2026-12-31T09:48:53+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 18519 fdatasync/s
4 workers with 0.5 CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### steady

|  | p50 ms | p95 ms | p99 ms | max ms | producer p95 +ms | PG CPUs | worker CPUs | worker MB | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|---|---|---|---|
| namastack-defaults | 14989.7 (14495.1..15204.7) | 27167.1 (26677.7..27760.5) | 28505.7 (28356.8..29260.6) | 29346 (29318..30465) | 0.26 (0.11..0.50) | 0.04 (0.04..0.04) | 0.08 (0.08..0.08) | 172 (162..176) | 0.02 (0.00..0.03) | 1.3 (1.0..5.1) | 0/3 |

### Reconciliation, all rounds

| | committed | never delivered | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|
| namastack-defaults | 7732 | 0 | 0 | 0 | 0 | 11.5 / 13.4 |
