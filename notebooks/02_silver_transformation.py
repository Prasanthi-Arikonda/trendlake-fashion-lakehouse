# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Cell 1: Settings + a health report of bronze transactions (before cleaning)
from pyspark.sql import functions as F

CATALOG = "trendlake"
bronze_tx = spark.table(f"{CATALOG}.bronze.transactions")

profile = bronze_tx.agg(
    F.count("*").alias("total_rows"),
    F.min("t_dat").alias("first_date"),
    F.max("t_dat").alias("last_date"),
    F.sum(F.col("customer_id").isNull().cast("int")).alias("null_customer_id"),
    F.sum(F.col("article_id").isNull().cast("int")).alias("null_article_id"),
    F.sum(F.col("price").isNull().cast("int")).alias("null_price"),
    F.min(F.col("price").cast("double")).alias("min_price"),
    F.max(F.col("price").cast("double")).alias("max_price"),
    F.countDistinct("sales_channel_id").alias("distinct_channels"),
)

display(profile)

# COMMAND ----------

# Cell 2: Are there rows that are exact copies of each other?
key_cols = ["t_dat", "customer_id", "article_id", "price", "sales_channel_id"]

total_rows = bronze_tx.count()
distinct_rows = bronze_tx.select(key_cols).distinct().count()

print(f"Total rows:          {total_rows:,}")
print(f"Distinct rows:       {distinct_rows:,}")
print(f"Exact repeat rows:   {total_rows - distinct_rows:,}")

# COMMAND ----------

# Cell 3: Build silver.transactions
# - Collapse exact repeat rows into a quantity column (per Kaggle: duplicates = multiple units)
# - Convert text columns to proper types
# - Add time columns used by the weekly analysis

silver_tx = (
    bronze_tx
    .groupBy("t_dat", "customer_id", "article_id", "price", "sales_channel_id")
    .agg(F.count("*").cast("int").alias("quantity"))
    .select(
        F.to_date("t_dat", "yyyy-MM-dd").alias("sale_date"),
        "customer_id",
        "article_id",                                    # stays text: keeps leading zeros
        F.col("sales_channel_id").cast("int").alias("sales_channel_id"),
        F.col("price").cast("double").alias("unit_price"),
        "quantity",
    )
    .withColumn("sales_value", F.col("unit_price") * F.col("quantity"))
    .withColumn("week_start", F.date_trunc("week", "sale_date").cast("date"))  # Monday of that week
    .withColumn("year", F.year("sale_date"))
    .withColumn("month", F.month("sale_date"))
    .withColumn(
        "season",
        F.when(F.col("month").isin(12, 1, 2), "Winter")
         .when(F.col("month").isin(3, 4, 5), "Spring")
         .when(F.col("month").isin(6, 7, 8), "Summer")
         .otherwise("Autumn"),
    )
)

(silver_tx.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.silver.transactions"))

# Verify: rows should equal the distinct count, and total units should equal the bronze row count
check = spark.table(f"{CATALOG}.silver.transactions").agg(
    F.count("*").alias("silver_rows"),
    F.sum("quantity").alias("total_units"),
)
display(check)

# COMMAND ----------

# Cell 4: Build silver.articles (product catalog)
# Keep only the descriptive columns we need, trim stray spaces, one row per article

bronze_articles = spark.table(f"{CATALOG}.bronze.articles")

keep_cols = [
    "article_id",                    # unique product ID (text, keeps leading zeros)
    "product_code",                  # groups color variants of the same product
    "prod_name",                     # product name, e.g. "Strap top"
    "product_type_name",             # e.g. "Vest top", "Trousers"
    "product_group_name",            # e.g. "Garment Upper body"
    "graphical_appearance_name",     # pattern, e.g. "Solid", "Stripe"
    "colour_group_name",             # detailed color, e.g. "Light Blue"
    "perceived_colour_master_name",  # simple color family, e.g. "Blue"
    "department_name",
    "index_group_name",              # e.g. "Ladieswear", "Menswear"
    "section_name",
    "garment_group_name",
]

silver_articles = (
    bronze_articles
    .select([F.trim(F.col(c)).alias(c) for c in keep_cols])
    .dropDuplicates(["article_id"])
)

(silver_articles.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.silver.articles"))

# Verify: one row per article, and no missing product types
check = spark.table(f"{CATALOG}.silver.articles").agg(
    F.count("*").alias("rows"),
    F.countDistinct("article_id").alias("unique_article_ids"),
    F.sum(F.col("product_type_name").isNull().cast("int")).alias("missing_product_type"),
)
display(check)

# COMMAND ----------

# Cell 5: Build silver.customers
# Keep only what we need, fix types, standardize labels, add age bands

bronze_customers = spark.table(f"{CATALOG}.bronze.customers")

silver_customers = (
    bronze_customers
    .select(
        "customer_id",
        F.col("age").cast("int").alias("age"),
        F.coalesce(F.upper(F.trim("club_member_status")), F.lit("UNKNOWN")).alias("club_member_status"),
        F.coalesce(F.upper(F.trim("fashion_news_frequency")), F.lit("UNKNOWN")).alias("fashion_news_frequency"),
    )
    .withColumn(
        "age_band",
        F.when(F.col("age").isNull(), "Unknown")
         .when(F.col("age") < 25, "Under 25")
         .when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44")
         .when(F.col("age") < 55, "45-54")
         .otherwise("55+"),
    )
    .dropDuplicates(["customer_id"])
)

(silver_customers.write
   .mode("overwrite")
   .option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.silver.customers"))

# Verify
check = spark.table(f"{CATALOG}.silver.customers").agg(
    F.count("*").alias("rows"),
    F.countDistinct("customer_id").alias("unique_customers"),
    F.sum(F.col("age").isNull().cast("int")).alias("missing_age"),
    F.min("age").alias("min_age"),
    F.max("age").alias("max_age"),
)
display(check)

# See how the labels look after standardizing
display(spark.table(f"{CATALOG}.silver.customers")
        .groupBy("fashion_news_frequency").count()
        .orderBy(F.desc("count")))

# COMMAND ----------

# Cell 6: Silver data quality checks (business rules that must always be true)

tx = spark.table(f"{CATALOG}.silver.transactions")
articles = spark.table(f"{CATALOG}.silver.articles")
customers = spark.table(f"{CATALOG}.silver.customers")

checks = {
    "no missing sale_date": tx.filter(F.col("sale_date").isNull()).count(),
    "unit_price > 0": tx.filter(F.col("unit_price") <= 0).count(),
    "quantity >= 1": tx.filter(F.col("quantity") < 1).count(),
    "every sold article exists in catalog": tx.join(articles, "article_id", "left_anti").count(),
    "every buyer exists in customers": tx.join(customers, "customer_id", "left_anti").count(),
}

results = [(rule, bad_rows, "PASS" if bad_rows == 0 else "FAIL") for rule, bad_rows in checks.items()]
display(spark.createDataFrame(results, ["rule", "bad_rows", "status"]))