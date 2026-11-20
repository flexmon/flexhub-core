# flexdb-wasm vs DuckDB-WASM — 10-run comparison (2026-10-10)

`crates/flexdb-wasm/bench/duckdb`, headless Chrome 154 on the developer Mac. There were
10 runs per engine build, alternating *before* and *now*, each in a fresh browser.

- **store before:** commit `1116c8d`, before dictionary grouping and dictionary merging at streaming ingest.
- **store now, store·worker, no store, DuckDB:** the current working tree. *no store* is
  flexdb-wasm over a plain Arrow table, built from the same data as DuckDB's.
- **Results:** every query result was identical across all engines in all 20 runs.

**Caveat:** another Chrome tab was using about 2 CPU cores for the whole series. About half the
runs were slowed 2–3× on every engine at once. That inflates the means and their
standard deviations; the medians are robust to it. Each run's query time is itself the median of 5.

Reproduce:

```bash
node run.mjs --runs 10 > now.json
node run.mjs --runs 10 --engine-dir <worktree at 1116c8d>/crates/flexdb-wasm > before.json
node summarize.mjs now.json before.json [--median]
```

## Medians over runs

### Boot (ms)

| | flexdb-wasm | store·worker | DuckDB-WASM |
|---|---|---|---|
| compile + init | 219.1 | 303.6 | 780.5 |

### Datasets

| dataset | rows | flex bytes (fetched) | store columns | no-store / DuckDB columns | Parquet |
|---|---|---|---|---|---|
| revenue | 3,600,000 | 2.1 MB | 7 | 7 | 34.1 MB |
| aircraft | 3,600,000 | 24.5 MB | 11 | 11 | 53.6 MB |
| demand | 3,051,656 | 50.7 MB | 7 | 7 | 13.7 MB |
| supply | 35,118 | 9.9 MB | 78 | 11 | 0.6 MB |

### Load time (ms, fetch excluded)

| dataset | store before | store now | store·worker | no store (decode + Arrow + register) | DuckDB A (decode + Arrow + insert) | DuckDB B (Parquet) |
|---|---|---|---|---|---|---|
| revenue | 52.1 | 49.5 | 61.9 | 101.9 | 488.4 | 428.0 |
| aircraft | 340.6 | 297.3 | 342.5 | 268.3 | 728.6 | 798.9 |
| demand | 117.9 | 104.1 | 109.6 | 743.4 | 998.7 | 317.4 |
| supply | 196.5 | 286.6 | 217.5 | 92.3 | 111.9 | 10.1 |

### Memory footprint after load

| dataset | store before | store now (decoded data) | store·worker | no store (Arrow data) | DuckDB (buffer manager growth) |
|---|---|---|---|---|---|
| revenue | 15.1 MB | 15.1 MB | 15.1 MB | 129.6 MB | 225.0 MB |
| aircraft | 86.9 MB | 86.9 MB | 86.9 MB | 187.2 MB | 318.4 MB |
| demand | 48.8 MB | 48.8 MB | 48.8 MB | 122.1 MB | 201.7 MB |
| supply | 54.2 MB | 51.7 MB | 51.7 MB | 2.6 MB | 8.3 MB |
| **total** | 205.0 MB | 202.6 MB | 202.6 MB | 441.5 MB | 753.5 MB (total) |

### Queries (ms, median over runs of each run's median of 5)

| query | store before | store now | store·worker | no store | DuckDB | DuckDB ÷ store now | results |
|---|---|---|---|---|---|---|---|
| COUNT(*) 3.6M rows | 1.66 | 1.60 | 2.31 | 0.64 | 1.09 | 0.68× | all same |
| SUM 3.6M rows | 3.35 | 3.13 | 3.63 | 3.29 | 7.40 | 2.36× | all same |
| GROUP BY airline (dictionary) | 157.1 | 61.3 | 62.2 | 67.7 | 125.7 | 2.05× | all same |
| GROUP BY integer key | 79.8 | 70.5 | 79.5 | 71.5 | 41.1 | 0.58× | all same |
| time series GROUP BY _epoch_start | 4.45 | 4.48 | 5.40 | 79.1 | 24.5 | 5.46× | all same |
| window: top 3 airlines per epoch | 217.7 | 127.3 | 131.3 | 120.6 | 149.2 | 1.17× | all same |
| CTE join across datasets | 205.3 | 86.7 | 90.2 | 80.9 | 213.1 | 2.46× | all same |
| row-level hash join 600k × 600k | 73.2 | 75.6 | 77.4 | 84.8 | 35.8 | 0.47× | all same |
| p95 by airline (approximate) | 44.9 | 29.0 | 34.4 | 24.3 | 96.1 | 3.32× | same (DuckDB approx.) |
| bbox filter (one epoch) | 3.01 | 3.35 | 3.66 | 54.4 | 2.34 | 0.70× | all same |
| H3 parent rollup (3M rows) | 13.9 | 13.7 | 13.5 | 14.0 | 15.1 | 1.10× | all same |
| time filter (last 10 of 60 epochs) | 2.15 | 2.20 | 2.96 | 7.69 | 28.2 | 12.80× | all same |

### Queries — streaming dataset (live gfb-streaming windows) (ms, median over runs of each run's median of 5)

| query | store before | store now | store·worker | no store | DuckDB | DuckDB ÷ store now | results |
|---|---|---|---|---|---|---|---|
| terminals per minute (COUNT DISTINCT) | 9.57 | 5.33 | 6.98 | 7.76 | 3.47 | 0.65× | all same |
| GROUP BY realm (per-window dictionaries) | 3.79 | 3.09 | 3.52 | 2.96 | 2.42 | 0.79× | all same |
| capacity by minute × satellite | 4.32 | 4.31 | 4.48 | 3.75 | 2.55 | 0.59× | all same |
| top 20 terminals by avg FL speed | 5.44 | 3.14 | 3.71 | 4.66 | 2.33 | 0.74× | all same |
| one realm, per minute | 3.00 | 3.01 | 3.87 | 2.69 | 1.73 | 0.58× | all same |
| last 10 minutes (epoch filter) | 2.14 | 1.94 | 2.65 | 1.70 | 1.05 | 0.54× | all same |
| bbox CONUS, one minute | 2.03 | 2.01 | 2.42 | 2.18 | 0.93 | 0.46× | all same |

## Means ± standard deviation over runs

### Boot (ms)

| | flexdb-wasm | store·worker | DuckDB-WASM |
|---|---|---|---|
| compile + init | 271.0 ± 142.7 | 344.8 ± 142.7 | 945.7 ± 433.8 |

### Datasets

| dataset | rows | flex bytes (fetched) | store columns | no-store / DuckDB columns | Parquet |
|---|---|---|---|---|---|
| revenue | 3,600,000 | 2.1 MB | 7 | 7 | 34.1 MB |
| aircraft | 3,600,000 | 24.5 MB | 11 | 11 | 53.6 MB |
| demand | 3,051,656 | 50.7 MB | 7 | 7 | 13.7 MB |
| supply | 35,118 | 9.9 MB | 78 | 11 | 0.6 MB |

### Load time (ms, fetch excluded)

| dataset | store before | store now | store·worker | no store (decode + Arrow + register) | DuckDB A (decode + Arrow + insert) | DuckDB B (Parquet) |
|---|---|---|---|---|---|---|
| revenue | 61.9 ± 21.6 | 59.9 ± 20.5 | 75.9 ± 38.7 | 117.7 ± 39.4 | 580.6 ± 237.7 | 586.1 ± 300.7 |
| aircraft | 414.3 ± 178.6 | 366.7 ± 150.1 | 410.9 ± 178.7 | 325.0 ± 135.4 | 914.3 ± 413.1 | 1132.1 ± 661.5 |
| demand | 141.9 ± 67.6 | 115.7 ± 41.6 | 133.7 ± 52.9 | 876.0 ± 330.5 | 1171.7 ± 448.1 | 514.4 ± 308.6 |
| supply | 256.7 ± 136.5 | 324.1 ± 126.3 | 242.0 ± 95.1 | 101.8 ± 40.0 | 127.5 ± 46.6 | 13.4 ± 6.9 |

### Memory footprint after load

| dataset | store before | store now (decoded data) | store·worker | no store (Arrow data) | DuckDB (buffer manager growth) |
|---|---|---|---|---|---|
| revenue | 15.1 MB | 15.1 MB | 15.1 MB | 129.6 MB | 225.0 MB |
| aircraft | 86.9 MB | 86.9 MB | 86.9 MB | 187.2 MB | 318.4 MB |
| demand | 48.8 MB | 48.8 MB | 48.8 MB | 122.1 MB | 201.7 MB |
| supply | 54.2 MB | 51.7 MB | 51.7 MB | 2.6 MB | 8.3 MB |
| **total** | 205.0 MB | 202.6 MB | 202.6 MB | 441.5 MB | 753.5 MB (total) |

### Queries (ms, mean ± sd of per-run medians)

| query | store before | store now | store·worker | no store | DuckDB | DuckDB ÷ store now | results |
|---|---|---|---|---|---|---|---|
| COUNT(*) 3.6M rows | 2.07 ± 0.92 | 1.85 ± 0.89 | 2.71 ± 1.27 | 0.91 ± 0.59 | 1.51 ± 0.84 | 0.82× | all same |
| SUM 3.6M rows | 4.45 ± 2.20 | 4.06 ± 2.07 | 4.79 ± 2.52 | 4.18 ± 1.98 | 9.82 ± 5.61 | 2.42× | all same |
| GROUP BY airline (dictionary) | 220.3 ± 115.6 | 84.0 ± 45.5 | 86.4 ± 45.5 | 82.4 ± 38.1 | 166.9 ± 71.4 | 1.99× | all same |
| GROUP BY integer key | 101.1 ± 47.0 | 101.6 ± 54.2 | 101.5 ± 45.4 | 95.3 ± 41.8 | 58.3 ± 31.3 | 0.57× | all same |
| time series GROUP BY _epoch_start | 5.91 ± 3.14 | 6.35 ± 3.39 | 7.17 ± 3.64 | 101.4 ± 46.5 | 32.8 ± 13.4 | 5.16× | all same |
| window: top 3 airlines per epoch | 291.3 ± 152.1 | 173.0 ± 90.4 | 171.0 ± 85.5 | 165.5 ± 81.7 | 203.4 ± 95.5 | 1.18× | all same |
| CTE join across datasets | 254.9 ± 117.3 | 114.0 ± 54.1 | 111.1 ± 47.2 | 112.5 ± 56.7 | 274.3 ± 120.6 | 2.41× | all same |
| row-level hash join 600k × 600k | 90.4 ± 39.6 | 89.3 ± 37.2 | 107.8 ± 82.0 | 126.0 ± 89.7 | 57.5 ± 49.0 | 0.64× | all same |
| p95 by airline (approximate) | 56.2 ± 28.1 | 39.2 ± 19.9 | 44.6 ± 24.3 | 40.4 ± 31.4 | 138.9 ± 76.4 | 3.54× | same (DuckDB approx.) |
| bbox filter (one epoch) | 3.95 ± 2.05 | 4.02 ± 2.18 | 6.67 ± 8.57 | 78.8 ± 43.2 | 3.44 ± 3.52 | 0.86× | all same |
| H3 parent rollup (3M rows) | 17.7 ± 8.2 | 20.7 ± 13.6 | 20.5 ± 12.3 | 19.1 ± 10.0 | 20.7 ± 11.7 | 1.00× | all same |
| time filter (last 10 of 60 epochs) | 2.69 ± 1.26 | 2.89 ± 1.40 | 3.77 ± 2.00 | 10.4 ± 5.4 | 41.3 ± 30.7 | 14.31× | all same |

### Queries — streaming dataset (live gfb-streaming windows) (ms, mean ± sd of per-run medians)

| query | store before | store now | store·worker | no store | DuckDB | DuckDB ÷ store now | results |
|---|---|---|---|---|---|---|---|
| terminals per minute (COUNT DISTINCT) | 12.4 ± 6.6 | 7.57 ± 4.47 | 9.60 ± 6.31 | 10.2 ± 5.3 | 5.00 ± 3.50 | 0.66× | all same |
| GROUP BY realm (per-window dictionaries) | 5.09 ± 2.90 | 3.80 ± 1.80 | 6.12 ± 5.68 | 3.94 ± 1.89 | 3.17 ± 1.76 | 0.83× | all same |
| capacity by minute × satellite | 5.67 ± 3.09 | 5.45 ± 2.72 | 6.53 ± 4.07 | 4.92 ± 2.43 | 3.32 ± 1.57 | 0.61× | all same |
| top 20 terminals by avg FL speed | 7.38 ± 4.11 | 4.07 ± 2.12 | 5.35 ± 3.15 | 6.51 ± 3.36 | 3.27 ± 1.88 | 0.80× | all same |
| one realm, per minute | 3.84 ± 2.00 | 3.97 ± 1.92 | 5.81 ± 3.91 | 3.43 ± 1.64 | 2.41 ± 1.32 | 0.61× | all same |
| last 10 minutes (epoch filter) | 2.36 ± 1.15 | 2.38 ± 1.26 | 3.54 ± 2.30 | 2.14 ± 1.25 | 1.30 ± 0.71 | 0.55× | all same |
| bbox CONUS, one minute | 2.57 ± 1.31 | 2.47 ± 1.24 | 3.79 ± 2.82 | 3.10 ± 1.79 | 1.22 ± 0.72 | 0.49× | all same |
