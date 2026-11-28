# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Cell 1: Settings + find weeks that don't have a full 7 days of sales data
from pyspark.sql import functions as F

CATALOG = "trendlake"
tx = spark.table(f"{CATALOG}.silver.transactions")

days_per_week = (
    tx.groupBy("week_start")
      .agg(
          F.countDistinct("sale_date").alias("days_with_sales"),
          F.sum("quantity").alias("units"),
      )
)

print(f"Total weeks in the data: {days_per_week.count()}")

# Show only the weeks with fewer than 7 days of data
display(days_per_week.filter(F.col("days_with_sales") < 7).orderBy("week_start"))

# COMMAND ----------

# Cell 2: Build gold.weekly_sales
# Grain: one row per week x product type x colour family x customer segment (index group)
# Only complete weeks (7 days of data) are included

articles = spark.table(f"{CATALOG}.silver.articles")

complete_weeks = days_per_week.filter(F.col("days_with_sales") == 7).select("week_start")

weekly_sales = (
    tx
    .join(complete_weeks, "week_start", "left_semi")   # keep only complete weeks
    .join(
        articles.select(
            "article_id",
            "product_group_name",
            "product_type_name",
            F.col("perceived_colour_master_name").alias("colour_family"),
            F.col("index_group_name").alias("customer_segment"),
        ),
        "article_id",
    )
    .groupBy("week_start", "product_group_name", "product_type_name", "colour_family", "customer_segment")
    .agg(
        F.sum("quantity").alias("units"),
        F.round(F.sum("sales_value"), 4).alias("sales_value"),
    )
    .withColumn("year", F.year("week_start"))
    .withColumn(
        "season",
        F.when(F.month("week_start").isin(12, 1, 2), "Winter")
         .when(F.month("week_start").isin(3, 4, 5), "Spring")
         .when(F.month("week_start").isin(6, 7, 8), "Summer")
         .otherwise("Autumn"),
    )
)

(weekly_sales.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.weekly_sales"))

# Verify: total units should equal all units minus the 2 partial weeks
check = spark.table(f"{CATALOG}.gold.weekly_sales").agg(
    F.count("*").alias("rows"),
    F.countDistinct("week_start").alias("weeks"),
    F.sum("units").alias("total_units"),
)
display(check)
print(f"Expected total_units: {31_788_324 - 165_807 - 64_996:,}")

# COMMAND ----------

# Cell 3: Build gold.product_type_trends
# Compares recent sales with last year (seasonal) and with the previous 4 weeks (momentum)

TREND_THRESHOLD_PCT = 20      # +/- % change needed to call something Trending or Slowing
MIN_LAST_4W_UNITS = 2000      # below this, numbers are too small to judge reliably

weekly_by_type = (
    spark.table(f"{CATALOG}.gold.weekly_sales")
    .groupBy("week_start", "product_group_name", "product_type_name")
    .agg(F.sum("units").alias("units"))
)

latest_week = weekly_by_type.agg(F.max("week_start")).first()[0]
print(f"Latest complete week starts on: {latest_week}")

days_back = F.datediff(F.lit(latest_week), F.col("week_start"))

trends = (
    weekly_by_type
    .groupBy("product_group_name", "product_type_name")
    .agg(
        F.sum(F.when(days_back.between(0, 21), F.col("units")).otherwise(0)).alias("last_4w_units"),
        F.sum(F.when(days_back.between(28, 49), F.col("units")).otherwise(0)).alias("prev_4w_units"),
        F.sum(F.when(days_back.between(364, 385), F.col("units")).otherwise(0)).alias("same_4w_last_year_units"),
    )
    .withColumn(
        "yoy_growth_pct",
        F.when(F.col("same_4w_last_year_units") > 0,
               F.round((F.col("last_4w_units") - F.col("same_4w_last_year_units"))
                       / F.col("same_4w_last_year_units") * 100, 1)),
    )
    .withColumn(
        "momentum_pct",
        F.when(F.col("prev_4w_units") > 0,
               F.round((F.col("last_4w_units") - F.col("prev_4w_units"))
                       / F.col("prev_4w_units") * 100, 1)),
    )
    .withColumn(
        "trend_label",
        F.when(F.col("product_type_name") == "Unknown", "Unclassified")
         .when(F.col("last_4w_units") < MIN_LAST_4W_UNITS, "Low volume")
         .when(F.col("yoy_growth_pct").isNull(), "New")
         .when((F.col("yoy_growth_pct") >= TREND_THRESHOLD_PCT) & (F.col("momentum_pct") >= 0), "Trending")
         .when((F.col("yoy_growth_pct") <= -TREND_THRESHOLD_PCT) & (F.col("momentum_pct") <= 0), "Slowing")
         .otherwise("Steady"),
    )
    .withColumn("as_of_week", F.lit(latest_week))
)

(trends.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.product_type_trends"))

# How many product types got each label?
display(spark.table(f"{CATALOG}.gold.product_type_trends")
        .groupBy("trend_label").count().orderBy(F.desc("count")))

# Biggest movers among product types with enough volume
display(spark.table(f"{CATALOG}.gold.product_type_trends")
        .filter(F.col("trend_label").isin("Trending", "Slowing"))
        .orderBy(F.desc("yoy_growth_pct")))

# COMMAND ----------

from pyspark.sql import Window
# Cell 4: Sanity checks on the trend results

t = spark.table(f"{CATALOG}.gold.product_type_trends")

# Check 1: What share of recent sales do the "Low volume" product types represent?
display(
    t.groupBy("trend_label")
     .agg(F.sum("last_4w_units").alias("last_4w_units"))
     .withColumn("share_of_units_pct",
                 F.round(F.col("last_4w_units") / F.sum("last_4w_units").over(Window.partitionBy()) * 100, 1))
     .orderBy(F.desc("last_4w_units"))
)

# Check 2: Overall H&M sales change vs the same 4 weeks last year (all product types together)
totals = t.agg(
    F.sum("last_4w_units").alias("last_4w_units"),
    F.sum("same_4w_last_year_units").alias("same_4w_last_year_units"),
).first()
overall_yoy = (totals["last_4w_units"] - totals["same_4w_last_year_units"]) / totals["same_4w_last_year_units"] * 100
print(f"Overall YoY change in units: {overall_yoy:.1f}%")