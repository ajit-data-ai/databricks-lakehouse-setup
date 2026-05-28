# Databricks notebook: Silver layer transformation
# Cleans, deduplicates, and normalises bronze data into typed silver tables.
# Uses Delta MERGE INTO for idempotent upserts.

from pyspark.sql import functions as F
from delta.tables import DeltaTable

BRONZE_TABLE = spark.conf.get("pipeline.bronze_table", "catalog.bronze.sales_raw")
SILVER_TABLE = spark.conf.get("pipeline.silver_table", "catalog.silver.sales")
CHECKPOINT   = spark.conf.get("pipeline.checkpoint",   "/checkpoints/silver/sales")


def transform_bronze(df):
    return (
        df
        .filter(F.col("order_id").isNotNull())
        .dropDuplicates(["order_id", "_ingested_at"])
        .select(
            F.col("order_id").cast("long"),
            F.col("customer_id").cast("long"),
            F.col("product_id").cast("long"),
            F.to_date(F.col("order_date"), "yyyy-MM-dd").alias("order_date"),
            F.col("quantity").cast("integer"),
            F.col("unit_price").cast("decimal(12,2)"),
            (F.col("quantity").cast("integer") * F.col("unit_price").cast("decimal(12,2)"))
                .alias("gross_revenue"),
            F.col("discount_amount").cast("decimal(12,2)"),
            F.col("order_status"),
            F.col("channel"),
            F.col("region"),
            F.col("_ingested_at"),
        )
    )


def upsert_to_silver(micro_batch_df, batch_id):
    cleaned = transform_bronze(micro_batch_df)
    if DeltaTable.isDeltaTable(spark, SILVER_TABLE):
        silver = DeltaTable.forName(spark, SILVER_TABLE)
        (
            silver.alias("target")
            .merge(
                cleaned.alias("source"),
                "target.order_id = source.order_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        cleaned.write.format("delta").saveAsTable(SILVER_TABLE)


(
    spark.readStream
    .format("delta")
    .table(BRONZE_TABLE)
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
