# Databricks Lakehouse Setup

Medallion architecture on Databricks (Bronze → Silver → Gold) using Delta Lake, Unity Catalog, and Auto Loader, provisioned end-to-end with Terraform. Designed as a reusable template for Azure-based data platform projects.

## Architecture

```
Cloud Storage (ADLS Gen2 / S3)
    │  raw files (CSV, JSON, Parquet)
    ▼
01_bronze_ingestion.py
    Auto Loader (cloudFiles) — incremental, schema inference, exactly-once
    └── catalog.bronze.*  (Delta, append-only, full history)

02_silver_transform.py
    Dedup, cast, clean, MERGE INTO for idempotent upserts
    └── catalog.silver.*  (Delta, typed, deduplicated)

03_gold_mart.py
    Business aggregates: daily sales, customer LTV segments
    └── catalog.gold.*    (Delta, BI-ready, updated nightly)
```

All three notebooks run as tasks in a single Databricks Workflow (defined in Terraform), sharing one autoscaling job cluster.

## Infrastructure (Terraform)

| Resource | Purpose |
|---|---|
| `azurerm_databricks_workspace` | Premium SKU (required for Unity Catalog) |
| `databricks_metastore` | Unity Catalog metastore, attached to workspace |
| `databricks_schema` (×3) | bronze, silver, gold schemas under `catalog` |
| `databricks_cluster` | Autoscaling cluster (2–8 nodes, auto-terminates) |
| `databricks_job` | Workflow with bronze → silver → gold task DAG, 03:00 UTC cron |

```bash
cd terraform
terraform init
terraform apply
```

## Key design decisions

**Auto Loader over batch `spark.read`** — cloudFiles tracks which files have been processed using a RocksDB checkpoint. Adding new source files never requires a full re-scan, making the bronze layer O(new files) not O(all files).

**`availableNow=True` trigger** — processes all backlogged files in one run then exits, allowing the job to run on a schedule without a long-running streaming cluster.

**MERGE INTO in silver** — re-running the same notebook for the same partition is safe. Late-arriving records and upstream re-delivers are handled without duplicates.

**Unity Catalog** — all tables live in a three-level namespace (`catalog.schema.table`). Access is governed centrally, with column-level masking and row filters available for PII.

## Extending

To add a new data domain (e.g., `inventory`):
1. Add a `cloudFiles` read in `01_bronze_ingestion.py` pointing to the new source path
2. Add a `transform_bronze` + `upsert_to_silver` pair in `02_silver_transform.py`
3. Add aggregations to `03_gold_mart.py`
4. Add `databricks_schema` + `databricks_job` task entries in Terraform
