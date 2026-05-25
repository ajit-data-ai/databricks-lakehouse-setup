# Databricks notebook: Bronze layer ingestion
# Reads raw CSV/JSON from cloud storage into Delta Lake bronze tables.
# Auto Loader (cloudFiles) handles schema inference and incremental ingestion.

from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from delta.tables import DeltaTable

# -------------------------------------------------------------------
# Config — override via Databricks job parameters
# -------------------------------------------------------------------
SOURCE_PATH   = spark.conf.get("pipeline.source_path", "abfss://raw@mystorageaccount.dfs.core.windows.net/sales/")
BRONZE_TABLE  = spark.conf.get("pipeline.bronze_table", "catalog.bronze.sales_raw")
CHECKPOINT    = spark.conf.get("pipeline.checkpoint", "/checkpoints/bronze/sales")

# -------------------------------------------------------------------
# Auto Loader stream: picks up new files incrementally
# Handles schema evolution automatically with mergeSchema
# -------------------------------------------------------------------
stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("header", "true")
    .load(SOURCE_PATH)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
)

# Write to Delta bronze table with checkpointing for exactly-once delivery
(
    stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)          # process all available files then stop
    .toTable(BRONZE_TABLE)
)
