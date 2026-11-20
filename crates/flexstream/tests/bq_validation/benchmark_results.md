# FlexDB Benchmark Results

> Generated 2026-03-13 — All datasets verified after multi-manifest + MFB v2 fixes.

## Startup Summary

| Table | Format | Source | Files | Load |
|-------|--------|--------|-------|------|
| `aircraft_tracks` | GFB sharded | local | 24 shards | instant |
| `demand_metrics` | H3F sharded | local | 24 shards | instant |
| `airline_revenue` | MFB v2 sharded | local | 24 shards | instant |
| `statpush-mmlb-flqs` | MFB streaming | GCS | 52 files | 1.2s |
| `statpush-mmlb-rlqs` | MFB streaming | GCS | 52 files | 1.3s |
| `level2-ipfix-usage-metrics-us` | MFB streaming | GCS | 51 files | 7.0s |

**3 static tables** registered in 479ms — **3 streaming tables** loaded in background.

---

## GFB — `aircraft_tracks`

76,163 entities × 1,440 epochs

### Single Epoch (epoch=100) — 1,176ms

| airline | flights | avg_mbps | max_mbps |
|---------|---------|----------|----------|
| South African Airways | 119 | 20.96 | 25.0 |
| Qantas | 222 | 20.74 | 25.0 |
| Cathay Pacific | 180 | 20.68 | 25.0 |
| Korean Air | 201 | 20.56 | 25.0 |
| Swiss | 153 | 20.52 | 25.0 |
| Emirates | 424 | 20.38 | 25.0 |
| KLM | 250 | 20.33 | 25.0 |
| Delta | 665 | 20.33 | 25.0 |
| American | 595 | 20.20 | 25.0 |
| Turkish Airlines | 332 | 20.18 | 25.0 |

### 10-Minute Window (epochs 100–109) — 1,237ms

| airline | flights | total_mbps | avg_mbps |
|---------|---------|------------|----------|
| Delta | 45,860 | 135,583 | 2.96 |
| American | 41,320 | 120,470 | 2.92 |
| United | 42,380 | 117,814 | 2.78 |
| Southwest | 38,100 | 109,461 | 2.87 |
| Emirates | 30,400 | 86,796 | 2.86 |
| Lufthansa | 30,770 | 83,991 | 2.73 |
| British Airways | 29,610 | 81,584 | 2.76 |
| Air France | 26,100 | 75,910 | 2.91 |
| Turkish Airlines | 22,970 | 67,178 | 2.92 |
| China Southern | 22,670 | 66,102 | 2.92 |

### 1-Hour Window with COUNT DISTINCT (epochs 0–59) — 1,271ms

| airline | unique_flights | avg_mbps |
|---------|---------------|----------|
| American | 677 | 19.82 |
| Qantas | 256 | 19.80 |
| ANA | 323 | 19.77 |
| LATAM | 317 | 19.73 |
| Korean Air | 235 | 19.67 |
| Singapore Airlines | 316 | 19.61 |
| Delta | 768 | 19.53 |
| KLM | 287 | 19.53 |
| British Airways | 458 | 19.50 |
| South African Airways | 138 | 19.46 |

---

## H3F — `demand_metrics`

1,472,833 cells × 1,440 epochs

### Single Epoch (epoch=500) — 3,013ms

| cells | avg_mbps | max_mbps |
|-------|----------|----------|
| 7,310 | 7.53 | 29.14 |

### 1-Hour Window by Region (epochs 720–779) — 3,898ms

| region | cell_epochs | total_mbps | avg_mbps |
|--------|------------|------------|----------|
| Asia | 1,384,381 | 12,950,415 | 9.35 |
| North America | 785,908 | 7,857,894 | 10.00 |
| Africa | 728,769 | 6,767,843 | 9.29 |
| Oceania | 613,433 | 5,503,932 | 8.97 |
| South America | 428,246 | 3,641,703 | 8.50 |
| Europe | 333,169 | 3,146,298 | 9.44 |
| Antarctica | 100,784 | 1,107,981 | 10.99 |

---

## MFB v2 — `airline_revenue`

76,163 entities × 1,440 epochs

### Single Epoch (epoch=100) — 420ms ⚡

| airline | revenue | flights |
|---------|---------|---------|
| Delta | $86.29 | 4,586 |
| American | $78.65 | 4,132 |
| United | $76.73 | 4,238 |
| Southwest | $73.52 | 3,810 |
| Emirates | $62.17 | 3,040 |
| Lufthansa | $60.17 | 3,077 |
| British Airways | $58.59 | 2,961 |
| Air France | $56.62 | 2,610 |
| Turkish Airlines | $52.80 | 2,297 |
| China Southern | $51.64 | 2,267 |

### 1-Hour Window (epochs 100–159) — 692ms ⚡

| airline | revenue | avg_rev |
|---------|---------|---------|
| Delta | $5,236.67 | $0.019 |
| American | $4,850.01 | $0.020 |
| United | $4,721.67 | $0.019 |
| Southwest | $4,523.78 | $0.020 |
| Emirates | $3,867.68 | $0.021 |
| Lufthansa | $3,694.50 | $0.020 |
| British Airways | $3,652.72 | $0.021 |
| Air France | $3,462.34 | $0.022 |
| Turkish Airlines | $3,272.69 | $0.024 |
| Qatar Airways | $3,240.76 | $0.024 |

---

## Streaming MFB — `statpush-mmlb-flqs`

52 GCS files (Forward Link)

### Bandwidth by Terminal Type — 4,740ms

| terminal_type | rows | gb |
|--------------|------|------|
| M3 | 5,197,670 | 17,380 |
| MT | 189,899 | 145 |
| MOBTEST | 41,828 | 0.01 |

---

## Streaming MFB — `statpush-mmlb-rlqs`

52 GCS files (Return Link)

### Bandwidth by Terminal Type — 4,957ms

| terminal_type | rows | gb |
|--------------|------|------|
| M3 | 5,285,673 | 4,029 |
| MT | 185,650 | 41 |
| MOBTEST | 35,607 | 0.01 |

---

## Streaming MFB — `level2-ipfix-usage-metrics-us`

51 GCS files

### Airline Bandwidth Usage — 48,174ms

| airline | gb_in | gb_out | flows |
|---------|-------|--------|-------|
| Delta | 6,304 | 899 | 25,955,229 |
| American | 5,510 | 732 | 22,482,688 |
| UnitedR | 1,783 | 304 | 9,750,900 |
| JetBlueR | 1,445 | 186 | 5,756,089 |
| Southwest | 1,347 | 165 | 4,485,364 |
| Porter | 394 | 43 | 1,200,782 |
| JetBlue | 317 | 49 | 1,751,756 |
| Aeromexico | 136 | 21 | 747,336 |
| United | 130 | 23 | 985,331 |
| Breeze | 106 | 13 | 519,012 |

---

## Timing Summary

| Dataset | Format | Query Type | Timing |
|---------|--------|-----------|--------|
| `aircraft_tracks` | GFB | single epoch | **1.2s** |
| `aircraft_tracks` | GFB | 10-min window | **1.2s** |
| `aircraft_tracks` | GFB | 1-hr COUNT DISTINCT | **1.3s** |
| `demand_metrics` | H3F | single epoch | **3.0s** |
| `demand_metrics` | H3F | 1-hr by region | **3.9s** |
| `airline_revenue` | MFB v2 | single epoch | **420ms** |
| `airline_revenue` | MFB v2 | 1-hr window | **692ms** |
| `statpush-mmlb-flqs` | MFB stream | full scan GROUP BY | **4.7s** |
| `statpush-mmlb-rlqs` | MFB stream | full scan GROUP BY | **5.0s** |
| `level2-ipfix-usage-metrics-us` | MFB stream | full scan GROUP BY | **48.2s** |
