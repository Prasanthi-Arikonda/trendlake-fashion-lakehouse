# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Cell 1: Build gold.restock_priority for the top 10 product types
# Combines the 4-week forecast with the trend labels into one restock priority

from pyspark.sql import functions as F

CATALOG = "trendlake"
CHANGE_THRESHOLD_PCT = 20   # expected % rise/fall needed for High/Low priority
LOW_CONFIDENCE_WAPE = 30    # back-test error above this = flag the forecast as less reliable

forecast = (
    spark.table(f"{CATALOG}.gold.demand_forecast")
    .groupBy("product_type_name")
    .agg(
        F.sum("forecast_units").alias("forecast_next_4w_units"),
        F.max("backtest_wape_pct").alias("backtest_wape_pct"),
    )
)

trends = spark.table(f"{CATALOG}.gold.product_type_trends").select(
    "product_type_name", "last_4w_units", "yoy_growth_pct", "trend_label"
)

restock = (
    forecast.join(trends, "product_type_name", "left")
    .withColumn(
        "expected_change_pct",
        F.round((F.col("forecast_next_4w_units") - F.col("last_4w_units")) / F.col("last_4w_units") * 100, 1),
    )
    .withColumn(
        "restock_priority",
        F.when(
            (F.col("expected_change_pct") >= CHANGE_THRESHOLD_PCT)
            | ((F.col("trend_label") == "Trending") & (F.col("expected_change_pct") > -CHANGE_THRESHOLD_PCT)),
            "High",
        )
        .when(
            (F.col("expected_change_pct") <= -CHANGE_THRESHOLD_PCT) | (F.col("trend_label") == "Slowing"),
            "Low",
        )
        .otherwise("Medium"),
    )
    .withColumn(
        "forecast_confidence",
        F.when(F.col("backtest_wape_pct") > LOW_CONFIDENCE_WAPE, "Low confidence").otherwise("OK"),
    )
    .withColumn(
        "priority_order",
        F.when(F.col("restock_priority") == "High", 1)
         .when(F.col("restock_priority") == "Medium", 2)
         .otherwise(3),
    )
    .orderBy("priority_order", F.desc("forecast_next_4w_units"))
)

(restock.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.restock_priority"))

display(spark.table(f"{CATALOG}.gold.restock_priority").orderBy("priority_order", F.desc("forecast_next_4w_units")))