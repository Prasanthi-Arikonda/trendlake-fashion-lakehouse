# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Cell 1: Settings + a reusable timing helper used by every experiment
import time
import statistics
from pyspark.sql import functions as F

CATALOG = "trendlake"
RUNS = 5          # timed runs per query; we report the median
results = []      # every benchmark result gets collected here

def benchmark(experiment, variant, build_query, runs=RUNS):
    """Run a query several times and record the median time in seconds."""
    build_query().collect()                 # warm-up run, not counted

    times = []
    for _ in range(runs):
        start = time.perf_counter()
        build_query().collect()             # .collect() forces Spark to actually run the query
        times.append(time.perf_counter() - start)

    median_s = statistics.median(times)
    results.append((experiment, variant, round(median_s, 3), round(min(times), 3), round(max(times), 3)))
    print(f"{experiment} | {variant}: median {median_s:.3f}s  (min {min(times):.3f}s, max {max(times):.3f}s)")
    return median_s

print("Benchmark helper ready.")

# COMMAND ----------

# Cell 2: Experiment 1 - Raw CSV file vs Delta table (same data, same query)
# Query: count sales rows per month

CSV_PATH = f"/Volumes/{CATALOG}/bronze/raw_files/transactions_train.csv"

csv_query = lambda: (
    spark.read.option("header", True).csv(CSV_PATH)
    .groupBy(F.substring("t_dat", 1, 7).alias("month"))
    .agg(F.count("*").alias("rows"))
)

delta_query = lambda: (
    spark.table(f"{CATALOG}.bronze.transactions")
    .groupBy(F.substring("t_dat", 1, 7).alias("month"))
    .agg(F.count("*").alias("rows"))
)

csv_time = benchmark("1. CSV vs Delta", "Raw CSV file", csv_query, runs=3)
delta_time = benchmark("1. CSV vs Delta", "Delta table (bronze)", delta_query, runs=3)

print(f"\nDelta was {csv_time / delta_time:.1f}x faster ({(1 - delta_time / csv_time) * 100:.0f}% less time)")

# COMMAND ----------

# Cell 3: Experiment 2 setup - an identical copy of silver.transactions, clustered by sale_date

spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.transactions_clustered
    CLUSTER BY (sale_date)
    AS SELECT * FROM {CATALOG}.silver.transactions
""")

spark.sql(f"OPTIMIZE {CATALOG}.silver.transactions_clustered")

# Compare how the two tables are physically stored
for table in ["transactions", "transactions_clustered"]:
    d = spark.sql(f"DESCRIBE DETAIL {CATALOG}.silver.{table}").first()
    print(f"{table:25s} files: {d['numFiles']:>4}   size: {d['sizeInBytes'] / 1e6:,.0f} MB   "
          f"clustered by: {d['clusteringColumns']}")

# Sanity check: both tables hold exactly the same rows
print("\nRow counts:",
      spark.table(f"{CATALOG}.silver.transactions").count(),
      spark.table(f"{CATALOG}.silver.transactions_clustered").count())

# COMMAND ----------

# Cell 4: Experiment 2 - same date-filtered query on unclustered vs clustered table
START, END = "2020-03-01", "2020-03-31"

def march_query(table):
    return lambda: (
        spark.table(f"{CATALOG}.silver.{table}")
        .filter(F.col("sale_date").between(START, END))
        .groupBy("sale_date")
        .agg(F.sum("quantity").alias("units"), F.sum("sales_value").alias("sales_value"))
    )

unclustered_time = benchmark("2. Clustering", "Unclustered", march_query("transactions"))
clustered_time = benchmark("2. Clustering", "Clustered by sale_date", march_query("transactions_clustered"))

print(f"\nClustered was {unclustered_time / clustered_time:.1f}x faster "
      f"({(1 - clustered_time / unclustered_time) * 100:.0f}% less time)\n")

# How many files actually contain March 2020 rows in each table?
for table in ["transactions", "transactions_clustered"]:
    total_files = spark.sql(f"DESCRIBE DETAIL {CATALOG}.silver.{table}").first()["numFiles"]
    files_with_march = (
        spark.table(f"{CATALOG}.silver.{table}")
        .filter(F.col("sale_date").between(START, END))
        .select(F.col("_metadata.file_path"))
        .distinct()
        .count()
    )
    print(f"{table:25s} files containing March 2020 rows: {files_with_march} of {total_files}")

# COMMAND ----------

# Cell 5: Experiment 3 - the same dashboard query from silver (row-level) vs gold (pre-summarized)
# Query: weekly units per product type, over the 104 complete weeks

FIRST_FULL_WEEK, LAST_FULL_WEEK = "2018-09-24", "2020-09-14"

silver_query = lambda: (
    spark.table(f"{CATALOG}.silver.transactions")
    .filter(F.col("week_start").between(FIRST_FULL_WEEK, LAST_FULL_WEEK))
    .join(spark.table(f"{CATALOG}.silver.articles").select("article_id", "product_type_name"), "article_id")
    .groupBy("week_start", "product_type_name")
    .agg(F.sum("quantity").alias("units"))
)

gold_query = lambda: (
    spark.table(f"{CATALOG}.gold.weekly_sales")
    .groupBy("week_start", "product_type_name")
    .agg(F.sum("units").alias("units"))
)

silver_time = benchmark("3. Silver vs Gold", "Silver (28.8M rows + join)", silver_query)
gold_time = benchmark("3. Silver vs Gold", "Gold (207K pre-summarized rows)", gold_query)

print(f"\nGold was {silver_time / gold_time:.1f}x faster ({(1 - gold_time / silver_time) * 100:.0f}% less time)")

# Fairness check: both must give exactly the same answer
s = silver_query().agg(F.count("*").alias("rows"), F.sum("units").alias("units")).first()
g = gold_query().agg(F.count("*").alias("rows"), F.sum("units").alias("units")).first()
print(f"Silver result: {s['rows']:,} rows, {s['units']:,} units")
print(f"Gold result:   {g['rows']:,} rows, {g['units']:,} units")

# COMMAND ----------

# Cell 6: Summary of all benchmark results + save them as a Delta table

summary = spark.createDataFrame(
    results, ["experiment", "variant", "median_seconds", "min_seconds", "max_seconds"]
).withColumn("measured_at", F.current_timestamp())

display(summary)

(summary.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.benchmark_results"))

print("Saved to trendlake.gold.benchmark_results")