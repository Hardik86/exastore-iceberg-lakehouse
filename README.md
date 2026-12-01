# Exastore Data Lakehouse on AWS (Apache Iceberg + S3 Tables)

An end-to-end **Medallion Architecture** data lakehouse built on AWS using **Apache Iceberg**, **AWS Glue (PySpark)**, **Amazon S3 Tables**, and **Amazon Athena**. Ingests Debezium CDC JSON and clickstream events through Bronze → Silver → Gold layers, with full Iceberg snapshot inspection and zero-copy time-travel.

## Architecture Overview

```mermaid
flowchart LR
    Raw[(S3 Raw Data\nCDC JSON + Clickstream)] --> BronzeJobs[AWS Glue PySpark\nCDC MERGE + Events Append]
    BronzeJobs --> Bronze[(Bronze Layer\nS3 + Glue Catalog\nIceberg v2)]
    Bronze --> SilverJob[AWS Glue PySpark\nDual-Catalog Enrichment]
    SilverJob --> Silver[(Silver Layer\nAmazon S3 Tables\nManaged Iceberg)]
    Silver --> GoldJob[AWS Glue PySpark\nBusiness Aggregations]
    GoldJob --> Gold[(Gold Layer\nAmazon S3 Tables\nManaged Iceberg)]
    Bronze & Silver & Gold --> Athena[Amazon Athena\nSQL Analytics & Time-Travel]
```

## Medallion Layer Summary

| Layer | Storage | Tables | Technique |
|-------|---------|--------|-----------|
| **Bronze** | S3 + Glue Catalog (Iceberg v2) | `orders`, `users`, `products`, `events` | CDC `MERGE INTO` upserts/deletes, append-only `INSERT INTO` |
| **Silver** | Amazon S3 Tables (Managed Iceberg) | `order_details`, `enriched_events`, `product_performance` | Dual-catalog joins, window functions, conversion funnels |
| **Gold** | Amazon S3 Tables (Managed Iceberg) | `customer_analytics`, `realtime_metrics` | Monthly customer/CLV and hourly traffic/revenue rollups |

## Architectural Decisions & Design Patterns

* **Split-Catalog Medallion Pattern:** Bronze uses standard S3 + Glue Data Catalog for raw ingestion control, while Silver and Gold use **Amazon S3 Tables** (managed Iceberg with automatic compaction and snapshot maintenance) accessed via `s3tablescatalog` federation.
* **CDC Upserts & Deletes (`MERGE INTO`):** Debezium CDC records (`c`, `u`, `d`) are deduplicated with `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY source_lsn DESC, ts_ms DESC)` and applied via Iceberg v2 `MERGE INTO`, using `COALESCE(after.id, before.id)` to preserve delete keys.
* **Hidden Partitioning:** `orders` uses `days(created_at)` for high-volume daily pruning; `users` and `products` use `months(created_at)` to prevent small-file proliferation.
* **Append-Only Clickstream:** Immutable event logs use `INSERT INTO` instead of `MERGE INTO` to avoid shuffle overhead and generate clean snapshots for time-travel.

## Data Quality & Validation Rules

* **Bronze Layer:** Single-pass Spark SQL DQ checks flag invalid `event_type` values, future timestamps, and null/invalid `user_id` records before insert. Athena post-load checks verify **0 duplicate `order_id` keys** across 2,133 orders.
* **Silver Layer:** Referential enrichment (`INNER JOIN` / `LEFT JOIN`), window-function validation for `customer_order_sequence` and running `customer_lifetime_value`, and zero-division guards for funnel conversion rates.
* **Gold Layer:** Monthly (`customer_analytics`) and hourly (`realtime_metrics`) rollups validated against Silver counts and revenue totals.

## Error Handling & Resilience

* **Per-Table Isolation:** Each CDC table runs inside an isolated `try/except` block with structured logging so a single table failure is captured cleanly.
* **Idempotent Re-runs:** Silver and Gold use `DROP TABLE IF EXISTS ... PURGE` followed by Iceberg v2 `df.writeTo().create()` for clean, repeatable refreshes on managed S3 Tables.

## Data Lineage & Iceberg Time-Travel

* **Audit Columns:** Every layer stamps processing metadata (`_processed_at`, `silver_processed_at`, `gold_processed_at`) alongside CDC `op`, `ts_ms`, and `source_lsn`.
* **Snapshot Inspection & Time-Travel:** Metadata tables (`orders$snapshots`, `orders$history`, `events$snapshots`) track file-level lineage. Re-running the Events Bronze job doubled `events` from **498 → 996 rows**, and Athena `FOR TIMESTAMP AS OF` cleanly restored the pre-reload **498-row** state.

## Repository Structure

```text
.
├── project.ipynb                                      # End-to-end orchestration, Athena validation & time-travel
├── glue-jobs/
│   ├── cdc-batch/src/iceberg-cdc-bronze-layer.py      # CDC Bronze (MERGE INTO)
│   ├── events/src/iceberg-events-bronze-layer.py      # Events Bronze (DQ + INSERT INTO)
│   ├── silver/src/iceberg-silver-layer.py             # Silver dual-catalog enrichment
│   └── gold/src/iceberg-gold-layer.py                 # Gold business aggregations
└── datasets/                                          # Sample CDC and clickstream JSON datasets
```

## AWS Services Used

* **AWS Glue (PySpark)** — Serverless ETL jobs for Bronze, Silver, and Gold layers
* **Amazon S3** — Raw datasets, Glue scripts, and Bronze Iceberg storage
* **Amazon S3 Tables** — Managed Apache Iceberg storage for Silver and Gold layers
* **Amazon Athena** — Interactive SQL validation, metadata inspection, and time-travel queries
* **Apache Iceberg (v2)** — ACID `MERGE INTO`, hidden partitioning, snapshots, and time-travel