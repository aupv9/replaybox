2026-12-31T09:56:49+00:00, worker as of revision 9312afe, 4 x Intel(R) Xeon(R) Processor @ 2.30GHz, 15.7 GB, PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), 18468 fdatasync/s
4 workers with 0.5 CPU each and 256m (Namastack 1g), PostgreSQL with 2 CPU and 4g

### max

|  | events/s | PG CPUs | worker CPUs | load CPUs | other CPUs | load avg | noisy |
|---|---|---|---|---|---|---|---|
| relaybox-8 | 1851 (1849..2005) | 1.97 (1.96..1.97) | 0.39 (0.38..0.39) | 0.30 (0.29..0.31) | 0.15 (0.09..0.19) | 3.9 (1.4..4.1) | 0/3 |
| relaybox-64 | 4669 (4269..5764) | 1.93 (1.89..1.96) | 0.65 (0.58..0.70) | 0.45 (0.41..0.48) | 0.05 (0.01..0.07) | 3.9 (2.3..4.9) | 0/3 |

### Reconciliation, all rounds

| | committed | never delivered | rolled back but delivered | out of order | duplicates | handler p50/p99 ms |
|---|---|---|---|---|---|---|
| relaybox-8 | 93422 | 0 | 0 | 0 | 0 | 11.4 / 48.2 |
| relaybox-64 | 172487 | 0 | 0 | 0 | 0 | 12.6 / 31.9 |
