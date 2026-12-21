# Enterprise Fraud & AML Graph Lakehouse Pipeline







An end-to-end **Big Data Fraud & Anti-Money Laundering (AML) Lakehouse Pipeline** built on **Databricks** using **PySpark, Spark SQL, Delta Lake, Unity Catalog, Distributed Graph Analytics, Probabilistic Data Structures, and Spark MLlib**.

This project demonstrates production-style Big Data engineering patterns—from dirty raw ingestion and dead-letter quarantine, through SCD Type 2 dimensions, event-time windowing, probabilistic sketches, multi-hop money-laundering cycle detection, leakage-safe ML pipelines, explainable alerting, Delta optimization, and executive SQL dashboards.

---

## Architecture Overview

```mermaid
flowchart LR
    A["Synthetic Payment & KYC Sources<br/>(Normal + AML Typologies + Dirty Events)"] --> B["Bronze Layer<br/>Raw Delta + Schema + Metadata"]
    B --> Q["Quarantine / Dead-Letter<br/>Malformed Rows + DQ Audit Log"]
    B --> C["Silver Layer<br/>Dedup, FX Norm, SCD Type 2<br/>MERGE INTO & Event-Time Windows"]
    C --> S["Probabilistic Sketches<br/>Bloom Filter, HLL, Quantiles"]
    C --> G["Gold Graph Analytics<br/>PageRank, Triangles, 3/4-Hop Cycles<br/>Label Propagation Communities"]
    C --> M["Gold ML Feature Store<br/>Point-in-Time Velocity + Graph + Sketches"]
    S --> M
    G --> M
    M --> ML["Spark MLlib Pipeline<br/>LR vs RF vs GBT (Weighted)"]
    ML --> AL["Alerting Engine<br/>Optimal F1 Threshold + Reason Codes"]
    AL --> V["Executive SQL Views<br/>Unity Catalog BI Layer"]
```

---

## Key Engineering Highlights

- **Medallion Architecture (`workspace.fraud_aml`)**: Clean separation of **Bronze → Silver → Gold → Serving** Delta tables with Unity Catalog governance and parameterized Databricks widgets (`env`, `catalog`, `schema`, `num_accounts`, `num_transactions`).
- **Data Quality & Observability Framework**: Automated null, negative-amount, and self-transfer checks that route corrupt records into `bronze_quarantine_tx`, deduplicate replays via deterministic windows, and log run-level pass rates to `dq_audit_metrics`.
- **Conformed Silver Layer & SCD Type 2**: Currency normalization to USD, cross-border/off-hours flags, `dim_accounts_scd2` with SHA-256 record hashing, and idempotent `MERGE INTO` upserts.
- **Event-Time Windowing & Streaming Readiness**: Ingestion-lag analysis, 1-hour tumbling velocity aggregations (`silver_window_velocity`), and a production Structured Streaming / Auto Loader blueprint with watermarking.
- **Probabilistic Data Structures (Big Data Sketches)**: Memory-bounded multi-hash **Bloom Filter** watchlist screening, **HyperLogLog** (`approx_count_distinct`) for counterparty/device/IP cardinality, and **approximate quantiles** (`approx_percentile`) for p50/p95/p99 spend profiles.
- **Distributed Graph Analytics (Pure PySpark)**:
  - Degree & monetary centrality + fan-in/fan-out structuring ratios
  - Weighted iterative **PageRank** with `.localCheckpoint()` lineage truncation
  - Undirected **Triangle Counting**
  - Directed **3-Hop & 4-Hop Cycle Detection** (`A → B → C → A`, `A → B → C → D → A`)
  - **Label Propagation** community detection for collusive rings
- **Leakage-Safe Feature Engineering & Distributed MLlib**: Strictly prior 24h/7d rolling windows, temporal train/val/test split, inverse-frequency class weights for imbalanced fraud, and side-by-side comparison of **Logistic Regression**, **Random Forest**, and **GBTClassifier** evaluated on **PR-AUC** and **ROC-AUC**.
- **Explainable Alerting Engine**: Dynamic validation-set threshold sweep maximizing F1-score, multi-tier severities (`CRITICAL`, `HIGH`, `MEDIUM`, `LOW`), SLA routing, and analyst reason codes (`NEAR_10K_STRUCTURING`, `SENDER_IN_3HOP_RING`, `WATCHLIST_BLOOM_HIT`, `VELOCITY_BURST_24H`, etc.).
- **Delta Lake Maintenance & Performance**: `OPTIMIZE` + `ZORDER`, `DESCRIBE HISTORY` Time Travel verification, broadcast joins, AQE (`spark.sql.adaptive.enabled`), and physical execution plan inspection (`explain()`).

---

## Unity Catalog Tables & Views (`workspace.fraud_aml`)

### Core Delta Tables

| Layer | Table Name | Purpose |
| :--- | :--- | :--- |
| Bronze | `bronze_raw_transactions` | Raw transactions partitioned by `_ingest_date` with lineage metadata |
| Bronze | `bronze_raw_accounts` | Raw KYC account master records |
| Bronze | `bronze_quarantine_tx` | Dead-letter table holding malformed records with `_dq_issue` tags |
| Audit | `dq_audit_metrics` | Run-level Data Quality counts and pass-rate observability |
| Ref | `ref_watchlist_accounts` | High-risk watchlist feeding Bloom Filter screening |
| Silver | `dim_accounts_scd2` | SCD Type 2 account dimension with `effective_from/to` and SHA-256 hash |
| Silver | `silver_tx` | Cleansed, deduplicated, FX-normalized transactions partitioned by `event_date` |
| Silver | `silver_window_velocity` | 1-hour event-time velocity & structuring window aggregations |
| Gold | `gold_account_sketches` | Bloom hits, HLL distinct counts, and approximate spend percentiles |
| Gold | `gold_graph_features` | Unified centrality, PageRank, triangles, 3-hop cycles, communities & risk index |
| Gold | `gold_cycles_3hop` / `gold_cycles_4hop` | Detected circular money-laundering rings |
| Gold | `gold_ml_features` | Leakage-safe point-in-time feature store for MLlib |
| Gold | `gold_model_metrics` | Model leaderboard (`val_pr_auc`, `val_roc_auc`) |
| Serving | `fraud_alerts` | Scored transactions with probabilities, severities & explainable reason codes |

### Executive SQL Serving Views

- `vw_exec_kpis` — Headline KPIs: total Silver transactions, total alerts, flagged amount, max 3-hop cycles.
- `vw_top_risk_accounts` — Accounts ranked by alert count and circular ring involvement.
- `vw_alerts_by_severity` — Hourly alert volume and exposure broken down by severity.
- `vw_analyst_triage_queue` — Prioritized alert queue with SLA tiers (`1h` / `4h` / `24h`) and reason codes.
- `vw_typology_performance` — Detection rate by AML typology (`RING_3HOP`, `STRUCTURING`, `MULE_FAN_IN`, `MULE_FAN_OUT`).
- `vw_dq_health` — Batch-level Data Quality pass rates and quarantine stats.
- `vw_fraud_ring_summary` — 3-hop circular rings scored by combined member graph risk index.

---

## Embedded AML Typologies

1. **3-Hop Circular Layering (`RING_3HOP`)** — Rapid round-trip transfers (`A → B → C → A`) designed to obscure fund origins.
2. **Smurfing / Structuring (`STRUCTURING`)** — Repeated transfers deliberately sized between `$8,600` and `$9,950` to evade `$10,000` CTR reporting thresholds.
3. **Mule Fan-In / Fan-Out (`MULE_FAN_IN`, `MULE_FAN_OUT`)** — Multiple feeders funneling funds into a mule account, followed by a rapid consolidated drain.
4. **Dirty & Late Events** — Duplicates, null senders, negative amounts, self-transfers, and >15-day late arrivals to validate pipeline resilience.

---

## How to Run in Databricks

1. Open **Databricks** (Free Edition / Serverless or Classic Cluster with DBR 13.3+ ML/Standard).
2. Import `Fraud_AML_Enterprise_Lakehouse_Pipeline.ipynb` into your Workspace (`Workspace → Import`).
3. *(Optional)* Adjust the top widgets (`env`, `num_accounts`, `num_transactions`, `pagerank_iters`).
4. Click **Run all** to create `workspace.fraud_aml`, populate all Medallion Delta tables, train and compare the ML models, generate alerts, and build the 7 SQL dashboard views.
5. Connect **Databricks SQL Dashboards** directly to the `vw_*` views to build a live AML monitoring board.

---

## Project Structure

```text
.
├── Fraud_AML_Enterprise_Lakehouse_Pipeline.ipynb   # Modular multi-cell Databricks/PySpark notebook
├── Big_Data_Study_Guide.md                         # Topic-by-topic study guide (Arabic + English terms)
└── README.md                                       # Project documentation
```

---

## Future Roadmap

- [ ] Replace batch replay with live **Kafka / Databricks Auto Loader** ingestion (`readStream`).
- [ ] Register champion ML model & feature lineage inside **MLflow Model Registry** and **Unity Catalog Feature Store**.
- [ ] Orchestrate notebook tasks via **Databricks Workflows / Delta Live Tables (DLT)** with automated DQ expectations.
- [ ] Add automated CI/CD unit tests (`pytest` + `chispa`) and GitHub Actions linting.
