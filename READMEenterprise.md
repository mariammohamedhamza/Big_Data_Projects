# Enterprise Big Data E-Commerce Intelligence Pipeline








An end-to-end, production-style **Big Data Lakehouse & Distributed ML pipeline** built in **PySpark** and compatible with both **Databricks Serverless (Unity Catalog Volumes)** and **local PySpark** environments. It solves four real-world e-commerce marketplace problems at scale—**near-duplicate spam review detection**, **market basket cross-sell mining**, **NLP-driven catalog clustering**, and **hybrid personalized recommendations with cold-start fallback**—unified inside a **Bronze → Silver → Gold** Medallion Architecture.

---

## Key Features & Engineering Highlights

- **Medallion Lakehouse Architecture (Bronze → Silver → Gold):** Strict separation of immutable raw ingestion, validated/quarantined Silver datasets partitioned by `year_month`, MLlib feature tables, and BI-ready Gold serving tables (`gold_product_360`, `gold_monthly_kpis`).
- **Data Quality & Dead-Letter Quarantine:** Explicitly audits nulls/invalid ratings, quarantines malformed records with `dq_error_reason`, normalizes mixed Unix timestamps (seconds vs. milliseconds), and generates a Data Quality Scorecard.
- **Databricks Serverless-Safe Design:** Uses pure PySpark DataFrame, Spark SQL, and MLlib APIs (zero `.rdd` calls) with Adaptive Query Execution (`AQE`), skew join handling, partition coalescing, broadcast joins, and `explain(mode="formatted")` verification.
- **Zero-Setup Dual Execution Mode:** Automatically ingests uploaded **Amazon Reviews (`*.jsonl`)** and **Instacart (`order_products__*.csv`)** datasets—or generates a realistic deterministic synthetic dataset (**12,000+ reviews**, **800 users**, **240 products**, **4,000 orders** with injected spam rings, latent category clusters, and DQ anomalies) when raw folders are empty.
- **Granular, Well-Documented Notebook Structure:** Organized into **9 sequential phases** with **137 focused cells** (74 Markdown narrative/theory cells + 63 atomic PySpark/SQL/Matplotlib code cells) for easy inspection, debugging, and presentation.

---

## Pipeline Architecture

```text
Raw Sources (Amazon Reviews JSONL + Instacart Orders CSV | Built-in Scale Generator)
                                       │
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ BRONZE LAYER (Immutable Raw Storage)                                         │
│ • Raw JSONL reviews, CSV order lines, product master metadata                │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ SILVER LAYER (Cleaned, Validated & Partitioned)                              │
│ • Schema casting, timestamp normalization (ms/s), deduplication              │
│ • Dead-Letter Quarantine table with dq_error_reason                          │
│ • Parquet partitioned by year_month for partition pruning                    │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ DISTRIBUTED MLlib & ANALYTICS ENGINES                                        │
│ 1. k-Shingling + MinHashLSH      → Near-duplicate & copy-paste spam risk     │
│ 2. FP-Growth vs 2-Pass SON       → Frequent itemsets & cross-sell rules      │
│ 3. TF-IDF + PCA + Bisect K-Means → Unsupervised catalog clustering & terms   │
│ 4. Tuned ALS + Cold-Start Hybrid → 3-signal personalized recommendations     │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ GOLD LAYER (Serving & Observability)                                         │
│ • gold_product_360 (ratings + spam risk tier + cluster + cross-sell degree)  │
│ • gold_monthly_kpis (rolling 3-month trends via Spark SQL Window Functions)  │
│ • gold_pipeline_metrics & Final Lakehouse Artifact Audit Manifest            │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Technical Modules Breakdown

| Phase | Module | Algorithms & Techniques | Output Artifacts |
| :--- | :--- | :--- | :--- |
| **1** | Setup & Tuning | Unity Catalog provisioning, AQE config, centralized `PipelineConfig` dataclass, `StageTimer` | Lakehouse directory scaffold |
| **2** | Bronze Ingestion | Raw JSONL/CSV ingestion, deterministic realistic data generator | `bronze/amazon_reviews`, `bronze/instacart_orders`, `bronze/products_meta` |
| **3** | Silver ETL & DQ | Null audit, Dead-Letter Quarantine, timestamp normalization, `partitionBy("year_month")`, EDA charts | `silver/reviews_partitioned`, `silver/reviews_quarantine`, `silver/baskets` |
| **4** | Similarity & Spam | Word 3-shingling (`NGram`), binary `HashingTF`, `MinHashLSH`, band blocking, mega-bucket capping, exact Jaccard | `features/lsh_duplicate_candidates`, `features/spam_product_risk` |
| **5** | Market Basket | MLlib `FPGrowth` (`support`, `confidence`, `lift`, `conviction`) vs. 2-Pass **SON** MapReduce-style benchmark | `features/fpgrowth_rules`, `features/son_frequent_pairs` |
| **6** | NLP Clustering | Bounded review aggregation (OOM-safe), `RegexTokenizer`, `StopWordsRemover`, `TF-IDF`, `PCA` (SVD equivalent), `BisectingKMeans` Silhouette sweep | `features/product_clusters_bisecting_kmeans`, `features/cluster_top_terms` |
| **7** | Hybrid Recommender | `StringIndexer`, `ALS` grid tuning (`rank`, `regParam`, `maxIter`), **RMSE / MAE / Precision@10 / Recall@10**, Bayesian popularity + cluster affinity blend | `features/hybrid_recommendations`, `features/cold_start_catalog` |
| **8** | Gold Analytics | Unified Product 360° join, Spark SQL `DENSE_RANK()` and rolling `AVG() OVER (...)` window queries | `gold/product_360`, `gold/monthly_kpis` |
| **9** | Performance Audit | `explain(mode="formatted")`, stage runtime chart, full Lakehouse artifact audit manifest | `gold/pipeline_metrics` |

---

## Repository Structure

```text
bigdata-ecommerce-intelligence/
├── Enterprise_BigData_Ecommerce_Pipeline.ipynb   # Main 9-phase PySpark notebook (137 cells)
├── README.md                                     # Project documentation & setup guide
├── Big_Data_Study_Guide.md                       # Bilingual Big Data study guide & interview prep
└── requirements.txt                              # Local PySpark dependencies (optional)
```

---

## How to Run

### Option A: Databricks Serverless (Recommended)
1. Upload `Enterprise_BigData_Ecommerce_Pipeline.ipynb` into your Databricks Workspace.
2. Ensure you have permissions to create a schema and Unity Catalog Volume (`workspace.bigdata_project.raw_and_parquet`), or update `catalog`, `schema`, and `volume` in `PipelineConfig` (Section **1.5**).
3. Run **All Cells** top-to-bottom.
   - If the Bronze directories are empty, the notebook automatically generates a deterministic 12,000-review / 4,000-order dataset so every stage produces verified metrics and visualizations.

### Option B: Local PySpark (Jupyter / VS Code)
1. Install dependencies:
   ```bash
   pip install pyspark numpy pandas matplotlib jupyter
   ```
2. Open and run the notebook:
   ```bash
   jupyter notebook Enterprise_BigData_Ecommerce_Pipeline.ipynb
   ```
3. The notebook automatically detects it is running outside Databricks and creates a local Lakehouse folder at `./bigdata_lakehouse`.

### Switching to Full Real-World Datasets
1. **Amazon Reviews 2023 (JSONL):** Upload `*.jsonl` files containing `parent_asin`, `user_id`, `rating`, `text`, and `timestamp` into `bronze/amazon_reviews/`.
2. **Instacart Market Basket (CSV):** Upload `order_products__prior.csv` (or `order_products__*.csv`) containing `order_id`, `product_id`, `add_to_cart_order`, and `reordered` into `bronze/instacart_orders/`.
3. Re-run the notebook—the pipeline automatically detects existing Bronze files and bypasses synthetic generation.

---

## Key Evaluation Metrics Tracked

- **Data Quality:** Bronze vs. Silver row counts, quarantine counts by `dq_error_reason`, and pass rate (%).
- **MinHashLSH:** Brute-force pair comparisons avoided, search-space reduction (%), Jaccard similarity distribution, and spam risk tiers (`HIGH` / `MEDIUM` / `LOW`).
- **Market Basket (FP-Growth vs. SON):** Wall-clock runtime, frequent itemset counts, pair recall of 2-Pass SON relative to FP-Growth, rule `confidence`, `lift`, and `conviction`.
- **Clustering:** PCA cumulative explained variance, Silhouette Score sweep across $k \in [3..8]$, and top representative keywords per cluster.
- **Recommender:** Matrix sparsity, warm-overlap coverage, **RMSE**, **MAE**, **Precision@10**, **Recall@10**, and cold-start fallback catalog.

---

## Future Production Extensions

- **Delta Lake & ACID Transactions:** Upgrade Parquet writes to `format("delta")` with time travel, `MERGE INTO` upserts, and Z-ORDER indexing.
- **Real-Time Streaming:** Ingest live review and clickstream events with **Apache Kafka + Spark Structured Streaming**.
- **Experiment Tracking & Orchestration:** Log ALS/Bisecting K-Means parameters and metrics to **MLflow** and schedule daily DAG runs via **Databricks Workflows** or **Apache Airflow**.
- **Semantic Embeddings:** Upgrade TF-IDF features to dense Transformer/Sentence-BERT embeddings indexed with vector search.

---

## License

MIT License — feel free to fork, extend, and adapt for learning and portfolio use.
