# Databricks notebook: Gold layer — business-ready aggregates
# Materialises daily sales summary and customer LTV into Unity Catalog gold tables.
# Scheduled via Databricks Workflows on the same job cluster as bronze/silver.

from pyspark.sql import functions as F

SILVER_TABLE     = spark.conf.get("pipeline.silver_table",  "catalog.silver.sales")
GOLD_DAILY_TABLE = spark.conf.get("pipeline.gold_daily",    "catalog.gold.sales_daily")
GOLD_LTV_TABLE   = spark.conf.get("pipeline.gold_ltv",      "catalog.gold.customer_ltv")


# ── Daily sales summary ────────────────────────────────────────────
daily = (
    spark.table(SILVER_TABLE)
    .groupBy("order_date", "channel", "region")
    .agg(
        F.count("order_id")                     .alias("order_count"),
        F.countDistinct("customer_id")          .alias("unique_customers"),
        F.round(F.sum("gross_revenue"), 2)      .alias("gross_revenue"),
        F.round(F.sum("gross_revenue") - F.sum("discount_amount"), 2).alias("net_revenue"),
        F.round(F.avg("gross_revenue"), 2)      .alias("aov"),
    )
    .withColumn("_updated_at", F.current_timestamp())
)

(
    daily.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("replaceWhere", f"order_date >= date_sub(current_date(), 7)")
    .saveAsTable(GOLD_DAILY_TABLE)
)


# ── Customer LTV ───────────────────────────────────────────────────
ltv = (
    spark.table(SILVER_TABLE)
    .groupBy("customer_id")
    .agg(
        F.count("order_id")                     .alias("order_count"),
        F.round(F.sum("net_revenue"), 2)        .alias("total_ltv"),
        F.round(F.avg("net_revenue"), 2)        .alias("avg_order_value"),
        F.min("order_date")                     .alias("first_order_date"),
        F.max("order_date")                     .alias("last_order_date"),
        F.datediff(F.max("order_date"), F.min("order_date")).alias("tenure_days"),
    )
    .withColumn(
        "ltv_segment",
        F.when(F.col("order_count") >= 10, "champion")
         .when(F.col("order_count") >= 5,  "loyal")
         .when(F.col("order_count") >= 2,  "repeat")
         .otherwise("one_time"),
    )
    .withColumn("_updated_at", F.current_timestamp())
)

(
    ltv.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_LTV_TABLE)
)

print("Gold tables refreshed successfully.")
