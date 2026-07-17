# Chapter 11 — Batch Processing

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Batch processing with Unix tools
- Simple log analysis via chained Unix commands (`grep`/`sort`/`uniq`/`awk`) is used as a teaching example of the **Unix philosophy**: small composable tools, explicit data flow, uniform interfaces (stdin/stdout).
- **Chain of commands vs custom program**: pipelines are transparent and inspectable at each stage but can be less efficient than one purpose-built program; the trade-off is composability/debuggability vs raw performance.
- **Sorting vs in-memory aggregation**: sorting lets you process datasets larger than memory (external sort, merge) — the conceptual root of how distributed batch frameworks handle "group by" at scale.

### Batch processing in distributed systems
- **Distributed filesystems** (HDFS-style) and **object stores** (S3/GCS/Azure Blob): the standard substrate for large-scale batch input/output today is increasingly object storage rather than HDFS.
- **Distributed job orchestration**: schedulers (Airflow, Dagster, or cloud-native equivalents) coordinate multi-step batch pipelines with dependencies, retries, and backfills.

### Batch processing models
- **MapReduce**: the foundational model (map → shuffle/sort → reduce) — largely superseded operationally but still the right mental model for understanding distributed batch computation.
- **Dataflow engines** (Spark, Flink batch mode): generalize MapReduce into arbitrary DAGs of operators, keeping intermediate data in memory where possible for much better performance than MapReduce's disk-materialized stages.
- **Shuffling data**: the expensive, network-heavy step of repartitioning data by key between map and reduce stages — usually the dominant cost in a batch job, and the main thing engine optimizations (Spark's shuffle service, etc.) target.
- **Joins and grouping, query languages, DataFrames**: higher-level APIs (Spark SQL/DataFrames) that compile down to the same underlying shuffle/aggregate primitives.

### Batch use cases
- **ETL**, **analytics**, **machine learning** (feature engineering, batch training), and **serving derived data** (building search indexes, recommendation tables, or materialized views that get published for online serving — the batch-side counterpart of the "derived data" theme from Ch.1/13).

## Architect takeaways for Spring Boot / microservices

1. **Batch processing is usually the wrong tool inside a microservice's request path** — this chapter's frameworks (Spark, Flink batch) are for large offline/scheduled jobs (nightly reporting, ML feature pipelines, bulk reindexing), not for real-time request handling. If a Spring Boot service is doing large in-JVM batch aggregation on the request thread, that's a strong signal the work belongs in a separate scheduled batch job or a dedicated data pipeline instead.
2. **Spring Batch is your framework-level answer to this chapter's concepts at moderate scale** — chunked reading/processing/writing, restart/retry/skip semantics, and step-based orchestration map directly onto "batch processing model" concerns (bounded memory via chunking ≈ external sort/shuffle avoidance). Reach for Spark/Flink only once data volume/parallelism genuinely exceeds what a well-tuned Spring Batch job on one or a few JVMs can do.
3. **"Serving derived data" is the direct link between this chapter and your microservices' read models** — a nightly batch job that rebuilds a search index, a recommendation table, or a reporting cache is architecturally the same pattern as the CQRS/derived-data ideas from Ch.1/3/13, just on a batch cadence instead of a streaming one. Decide deliberately between batch and streaming based on your actual freshness requirement, not habit.
4. **Idempotent, replayable job design matters as much here as in Ch.8's transaction/consumer design** — batch jobs fail and get re-run; design outputs (upserts into a versioned/staged table, then atomic swap) so a re-run doesn't corrupt or double-apply results.
5. **Prefer object storage (S3-compatible) over a custom distributed filesystem for batch input/output** in a cloud-native Spring Boot ecosystem — it integrates cleanly with managed Spark/EMR/Databricks or Flink offerings and avoids operating your own HDFS cluster, consistent with the Ch.1 cloud-vs-self-hosting trade-off.
