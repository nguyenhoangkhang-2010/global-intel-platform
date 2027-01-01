idle: 601 s, 552 messages, 552 new rows
bulk: 145 s, 446,421 messages, 446,421 new rows (3,072 messages/s)

| Component | Idle vCPU (fixed) | Marginal CPU-s per M obs | Net out per M obs | Disk write per M obs |
|---|---|---|---|---|
| ingest | 0.001 | 4.0 | 8.3 MB | 501.8 KB |
| kafka | 0.234 | 54.4 | 113.8 MB | 49.8 MB |
| flink | 0.129 | 242.4 | 340.8 MB | 1.1 GB |
| serving-db | 0.060 | 75.1 | 763.6 KB | 3.7 GB |
| lake-storage | 0.060 | 14.6 | 13.8 MB | 12.0 MB |
| lake-maintenance | 0.014 | 15.1 | 0 B | 0 B |
| transform | 0.013 | 4.6 | 68.5 KB | 2.0 MB |
| observability | 0.012 | 0.4 | 5.5 KB | 5.4 MB |

| Store | Bytes per new row |
|---|---|
| serving_db | 462 B |
| kafka | 45 B |
| lake | 15 B |

| Sustained rate | Monthly total | per million obs | Compute | Storage |
|---|---|---|---|---|
| 1 obs/s | $271 | $103.2440 | $271 | $0 |
| 10 obs/s | $272 | $10.3440 | $271 | $1 |
| 100 obs/s | $277 | $1.0540 | $271 | $6 |
| 1,000 obs/s | $328 | $0.1250 | $271 | $57 |
| 10,000 obs/s | $949 | $0.0361 | $377 | $572 |

Where it goes at 1,000 obs/s:

| Fleet | vCPU needed | Instances | USD/month |
|---|---|---|---|
| kafka | 0.48 | 1 x c7g.large | $53 |
| flink | 0.62 | 1 x c7g.large | $53 |
| serving-db | 0.23 | 1 x c7g.large | $53 |
| lake-storage | 0.12 | 1 x c7g.large | $53 |
| ops | 0.11 | 1 x m7g.large | $60 |
| storage (12 months kept) | | | $57 |
