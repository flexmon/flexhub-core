# 💰 FlexHub Cost & Benchmark Comparisons

Welcome to the **Cost & Resource Benchmarks** documentation. This section provides empirical, reproducible performance benchmarks and cost models derived from live production systems and high-scale validation suites.

---

## Benchmark Reports

| Report | Profile | Key Finding |
|---|---|---|
| [**Format Cost Comparison**](format-cost-comparison.md) | Multi-epoch geospatial & telemetry storage modeling | **14.6× storage and egress savings** via base-geometry deduplication and 1D epoch unrolling. |
| [**Streaming Compute: Flink vs FlexStream**](streaming-flink-vs-flexstream.md) | 70K msgs/sec, 16 partitions, 26M+ row exact match | **55× cheaper compute** ($64/mo single pod vs $3,539/mo 41-pod Flink cluster). |
| [**Storage & CDN Egress: Parquet vs Flex**](storage-and-cdn-egress.md) | 543M row geospatial reference | **14.6× to 73× smaller files** (1.74 GB Flex vs 25.4 GB GeoParquet / 127.6 GB GeoJSON). |
| [**Database Serving: BigQuery vs FlexDB**](database-serving-bigquery-vs-flexdb.md) | 21,420 monthly production queries | **35× to 536× cheaper** ($62/mo fixed pod compute vs $2,165–$27,880/mo per-TB scan billing). |
| [**Observability: Splunk/Datadog vs FlexLog**](logging-splunk-elk-vs-flexlog.md) | 1 TB/day network event & syslog stream | **78% to 93% operational savings** via edge tokenization and ONNX embedding clustering. |
| [**Python Analytics: Pandas vs PyFlex**](python-pandas-duckdb-vs-pyflex.md) | Local multi-gigabyte shard analysis | **Zero-copy C FFI** eliminates out-of-memory crashes on local developer workstations. |
