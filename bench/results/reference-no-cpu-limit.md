2026-12-31T09:24:17+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 21904 fdatasync/s
4 workers with unlimited CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### capacity

|  | events/s with p95 <= 500 ms | other CPUs | load avg | noisy |
|---|---|---|---|---|
| relaybox-32 | 2400 (1600..2400) | 0.02 (0.01..0.04) | 7.3 (5.8..11.2) | 0/3 |
| namastack | 3200 (3200..3200) | 0.00 (0.00..0.00) | 6.3 (6.1..15.5) | 0/3 |

### max

|  | events/s | PG CPUs | worker CPUs | load CPUs | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|
| relaybox-32 | 5240 (4805..5300) | 1.88 (1.87..1.95) | 0.58 (0.53..0.80) | 0.41 (0.38..0.58) | 0.13 (0.08..0.14) | 9.4 (8.8..10.4) | 0/3 |
| namastack | 18162 (17086..18840) | 0.79 (0.68..0.98) | 1.79 (1.57..2.00) | 0.83 (0.74..0.95) | 0.02 (0.01..0.03) | 14.6 (14.1..18.3) | 0/3 |

### Reconciliation, all rounds

| | committed | not reached in time | lost | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|---|
| relaybox-32 | 349047 | 0 | 0 | 0 | 0 | 0 | 11.9 / 44.1 |
| namastack | 1157703 | 0 | 0 | 0 | 0 | 0 | 16.6 / 58.1 |
