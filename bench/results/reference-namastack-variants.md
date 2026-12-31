2026-12-31T09:35:40+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 19052 fdatasync/s
4 workers with 0.5 CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### capacity

|  | events/s with p95 <= 500 ms | other CPUs | load avg | noisy |
|---|---|---|---|---|
| namastack-local | 6400 (4800..6400) | 0.00 (0.00..0.00) | 9.2 (5.9..9.3) | 0/3 |
| namastack-async | 3200 (2400..3200) | 0.00 (0.00..0.00) | 5.6 (5.5..10.6) | 0/3 |

### max

|  | events/s | PG CPUs | worker CPUs | load CPUs | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|
| namastack-local | 54791 (54366..60216) | 1.14 (1.11..1.90) | 1.29 (0.16..1.33) | 0.11 (0.02..0.12) | 0.01 (0.01..0.04) | 8.6 (6.6..11.8) | 0/3 |
| namastack-async | 14273 (2619..15868) | 0.69 (0.67..1.50) | 1.81 (0.68..1.82) | 0.82 (0.23..0.86) | 0.01 (0.00..0.05) | 14.3 (12.6..15.9) | 0/3 |

### Reconciliation, all rounds

| | committed | never delivered | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|
| namastack-local | 1597336 | 0 | 0 | 0 | 33200 | 10.2 / 40.0 |
| namastack-async | 833964 | 0 | 0 | 0 | 0 | 13.6 / 55.2 |
